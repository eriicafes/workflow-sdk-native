import { dirname } from "node:path";

/** What a build reads of `cargo metadata`. */
export interface Metadata {
  packages: Package[];
  workspace_members: string[];
  workspace_root: string;
  target_directory: string;
  resolve: { root: string | null; nodes: { id: string; deps: { pkg: string; dep_kinds: { kind: string | null }[] }[] }[] };
}

/** A package of `cargo metadata`. */
export interface Package {
  id: string;
  name: string;
  version: string;
  /** Where the package comes from, null for a path. */
  source: string | null;
  manifest_path: string;
  targets: { kind: string[] }[];
}

/** The Rust SDK's package, which the functions serve their handlers with. */
export const SDK_PACKAGE: string = "workflow-sdk-rs";

/**
 * Vercel's Rust runtime crate, which the functions serve their handlers
 * through, and the version a build adds when the project's lockfile holds
 * none.
 */
export const VERCEL_RUNTIME: { name: string; version: string } = { name: "vercel_runtime", version: "2.4.1" };

/**
 * Returns the packages the functions link: the ones named, or else the
 * project's root package. Each must have a library target. A name finds a
 * workspace member, or else the one package of that name the project
 * depends on.
 */
export function linkedPackages(metadata: Metadata, names?: string[]): Package[] {
  if (names === undefined) {
    const root = metadata.packages.find((pkg) => pkg.id === metadata.resolve.root);
    if (!root) throw new Error("workflow: the workspace has no root package; name the packages whose workflows the functions execute with the packages option");
    names = [root.name];
  }
  if (names.length === 0) throw new Error("workflow: the packages option names no packages");
  const members = metadata.packages.filter((pkg) => metadata.workspace_members.includes(pkg.id));
  return names.map((name) => {
    let pkg = members.find((member) => member.name === name);
    if (!pkg) {
      const found = metadata.packages.filter((candidate) => candidate.name === name);
      if (found.length > 1) throw new Error(`workflow: the project depends on ${found.length} versions of ${name}`);
      [pkg] = found;
    }
    if (!pkg) throw new Error(`workflow: the project has no package ${name}`);
    if (!pkg.targets.some((target) => target.kind.includes("lib") || target.kind.includes("rlib"))) {
      throw new Error(`workflow: ${name} has no library target; the functions link the workflows and steps of library crates`);
    }
    return pkg;
  });
}

/**
 * Returns the Rust SDK the packages depend on, which must be one copy of
 * it, so the functions register every package's workflows in one place.
 */
export function sdkPackage(metadata: Metadata, packages: Package[]): Package {
  let sdk: Package | undefined;
  for (const pkg of packages) {
    const found = pkg.name === SDK_PACKAGE ? pkg : dependency(metadata, pkg, SDK_PACKAGE);
    if (found && sdk && found.id !== sdk.id) {
      throw new Error(`workflow: the packages depend on two copies of ${SDK_PACKAGE}, ${sdk.id} and ${found.id}`);
    }
    sdk ??= found;
  }
  if (!sdk) throw new Error(`workflow: ${packages.map((pkg) => pkg.name).join(", ")} do not depend on ${SDK_PACKAGE}`);
  return sdk;
}

/** Returns the package named name that pkg depends on, directly or not. */
export function dependency(metadata: Metadata, pkg: Package, name: string): Package | undefined {
  const nodes = new Map(metadata.resolve.nodes.map((node) => [node.id, node]));
  const packages = new Map(metadata.packages.map((p) => [p.id, p]));
  const seen = new Set([pkg.id]);
  const queue = [pkg.id];
  while (queue.length) {
    for (const dep of nodes.get(queue.shift()!)?.deps ?? []) {
      if (seen.has(dep.pkg) || !dep.dep_kinds.some((kind) => kind.kind === null)) continue;
      const found = packages.get(dep.pkg);
      if (found?.name === name) return found;
      seen.add(dep.pkg);
      queue.push(dep.pkg);
    }
  }
  return undefined;
}

/**
 * Returns the Cargo.toml of the functions' crate, which names packages
 * app_0, app_1 and so on. A feature applies to every package, or, written
 * package/feature, to that package.
 */
export function cargoManifest({ packages, sdk, features, runtime }: {
  packages: Package[];
  sdk: Package;
  features: string[];
  runtime: string;
}): string {
  const toml = JSON.stringify;
  const list = (items: string[]) => `[${items.map((item) => toml(item)).join(", ")}]`;
  for (const feature of features) {
    const [name] = feature.split("/");
    if (feature.includes("/") && !packages.some((pkg) => pkg.name === name)) {
      throw new Error(`workflow: the feature ${feature} names ${name}, which the packages option does not list`);
    }
  }
  const apps = packages.map((pkg, index) => {
    const own = features.flatMap((feature) => {
      const at = feature.indexOf("/");
      if (at === -1) return [feature];
      return feature.slice(0, at) === pkg.name ? [feature.slice(at + 1)] : [];
    });
    const keys = own.length ? `, features = ${list(own)}` : "";
    return `app_${index} = { package = ${toml(pkg.name)}, ${source(pkg)}${keys} }\n`;
  });
  return `# Generated by @eriicafes/workflow-native. DO NOT EDIT.
[package]
name = "workflow-vercel"
version = "0.0.0"
edition = "2024"
publish = false

[[bin]]
name = "flow"
path = "flow.rs"

[[bin]]
name = "webhook"
path = "webhook.rs"

[dependencies]
${apps.join("")}${SDK_PACKAGE} = { ${source(sdk)}, features = ["vercel"] }
${VERCEL_RUNTIME.name} = ${toml(runtime)}
http = "1"
http-body-util = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }

[workspace]
`;
}

/**
 * Returns the dependency keys that name pkg's source as the project resolved
 * it, so the functions link the same copy of it as the library crate.
 */
export function source(pkg: Package): string {
  const toml = JSON.stringify;
  if (pkg.source === null) return `path = ${toml(dirname(pkg.manifest_path))}`;
  if (pkg.source === "registry+https://github.com/rust-lang/crates.io-index") {
    return `version = ${toml(`=${pkg.version}`)}`;
  }
  if (pkg.source.startsWith("git+")) {
    const url = new URL(pkg.source.slice("git+".length));
    url.hash = "";
    const reference = ["branch", "tag", "rev"].find((key) => url.searchParams.has(key));
    const value = reference && url.searchParams.get(reference);
    url.search = "";
    return `git = ${toml(url.href)}${reference ? `, ${reference} = ${toml(value)}` : ""}`;
  }
  throw new Error(`workflow: ${pkg.name} comes from ${pkg.source}; the build links it from crates.io, git or a path`);
}
