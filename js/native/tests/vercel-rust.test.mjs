import assert from "node:assert/strict";
import { execSync, spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { buildStep, WEBHOOK_REWRITE, withWorkflow } from "@eriicafes/workflow-native/vercel/rust";
import { cargoManifest, linkedPackages, sdkPackage, source } from "../dist/vercel/rust/cargo.mjs";
import { triggerTopic } from "../dist/vercel/shared.mjs";

const repo = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");

test("withWorkflow appends the build step and keeps the config", () => {
  const options = { packages: ["orders"], features: ["vercel"], maxDuration: 300 };
  assert.deepEqual(withWorkflow({ framework: "nextjs", buildCommand: "pnpm build" }, options), {
    framework: "nextjs",
    rewrites: [WEBHOOK_REWRITE],
    buildCommand: `pnpm build && ${buildStep(options)}`,
  });
});

test("the build step runs build from the project's install of the package", () => {
  assert.equal(
    buildStep(),
    `node --input-type=module -e 'const { build } = await import("@eriicafes/workflow-native/vercel/rust"); await build();'`,
  );
  assert.equal(
    buildStep({ dir: "it's" }),
    `node --input-type=module -e 'const { build } = await import("@eriicafes/workflow-native/vercel/rust"); await build({"dir":"it'\\''s"});'`,
  );
});

test("the flow trigger consumes the queues of WORKFLOW_QUEUE_NAMESPACE", (t) => {
  const namespace = process.env.WORKFLOW_QUEUE_NAMESPACE;
  t.after(() => {
    if (namespace === undefined) delete process.env.WORKFLOW_QUEUE_NAMESPACE;
    else process.env.WORKFLOW_QUEUE_NAMESPACE = namespace;
  });
  delete process.env.WORKFLOW_QUEUE_NAMESPACE;
  assert.equal(triggerTopic(), "__wkf_workflow_*");
  process.env.WORKFLOW_QUEUE_NAMESPACE = "";
  assert.equal(triggerTopic(), "__wkf_workflow_*");
  process.env.WORKFLOW_QUEUE_NAMESPACE = "eve2";
  assert.equal(triggerTopic(), "__eve2_wkf_workflow_*");
  for (const invalid of ["Eve", "2eve", "eve-2", "eve_2"]) {
    process.env.WORKFLOW_QUEUE_NAMESPACE = invalid;
    assert.throws(() => triggerTopic(), /WORKFLOW_QUEUE_NAMESPACE must be lowercase/);
  }
});

test("the functions link the SDK from the source the project resolved", () => {
  const pkg = (source, extra = {}) => ({ name: "workflow-sdk-rs", version: "1.2.3", source, manifest_path: "/sdk/Cargo.toml", ...extra });
  assert.equal(source(pkg("registry+https://github.com/rust-lang/crates.io-index")), `version = "=1.2.3"`);
  assert.equal(source(pkg(null)), `path = "/sdk"`);
  assert.equal(source(pkg("git+https://github.com/o/r#abc")), `git = "https://github.com/o/r"`);
  assert.equal(source(pkg("git+https://github.com/o/r?branch=dev#abc")), `git = "https://github.com/o/r", branch = "dev"`);
  assert.equal(source(pkg("git+https://github.com/o/r?rev=abc#abc")), `git = "https://github.com/o/r", rev = "abc"`);
  assert.throws(() => source(pkg("sparse+https://example.com/index/")), /crates.io, git or a path/);
});

test("the functions link the packages named, or the root package, and the SDK they depend on", () => {
  const lib = [{ kind: ["lib"] }];
  const metadata = {
    workspace_members: ["app", "tool", "other"],
    resolve: {
      root: "app",
      nodes: [
        { id: "app", deps: [{ pkg: "mid", dep_kinds: [{ kind: null }] }, { pkg: "dev", dep_kinds: [{ kind: "dev" }] }] },
        { id: "mid", deps: [{ pkg: "sdk", dep_kinds: [{ kind: null }] }] },
        { id: "other", deps: [{ pkg: "sdk2", dep_kinds: [{ kind: null }] }] },
      ],
    },
    packages: [
      { id: "app", name: "app", source: null, manifest_path: "/app/Cargo.toml", targets: lib },
      { id: "tool", name: "tool", source: null, manifest_path: "/tool/Cargo.toml", targets: [{ kind: ["bin"] }] },
      { id: "other", name: "other", source: null, manifest_path: "/other/Cargo.toml", targets: lib },
      { id: "mid", name: "mid", version: "0.3.0", source: "registry+https://github.com/rust-lang/crates.io-index", targets: lib },
      { id: "dev", name: "workflow-sdk-rs" },
      { id: "sdk", name: "workflow-sdk-rs", version: "1.0.0", source: null, manifest_path: "/sdk/Cargo.toml" },
      { id: "sdk2", name: "workflow-sdk-rs", version: "2.0.0", source: null, manifest_path: "/sdk2/Cargo.toml" },
    ],
  };
  assert.deepEqual(linkedPackages(metadata).map((pkg) => pkg.id), ["app"]);
  const packages = linkedPackages(metadata, ["app", "mid"]);
  assert.deepEqual(packages.map((pkg) => pkg.id), ["app", "mid"]);
  assert.throws(() => linkedPackages(metadata, ["tool"]), /no library target/);
  assert.throws(() => linkedPackages(metadata, ["missing"]), /no package missing/);
  assert.throws(() => linkedPackages(metadata, []), /names no packages/);
  assert.throws(() => linkedPackages({ ...metadata, resolve: { ...metadata.resolve, root: null } }), /packages option/);

  const sdk = sdkPackage(metadata, packages);
  assert.equal(sdk.id, "sdk");
  assert.throws(() => sdkPackage(metadata, linkedPackages(metadata, ["app", "other"])), /two copies/);

  const manifest = cargoManifest({ packages, sdk, features: ["prod", "mid/fast"], runtime: "=2.4.1" });
  assert.match(manifest, /^app_0 = \{ package = "app", path = "\/app", features = \["prod"\] \}$/m);
  assert.match(manifest, /^app_1 = \{ package = "mid", version = "=0.3.0", features = \["prod", "fast"\] \}$/m);
  assert.match(manifest, /^workflow-sdk-rs = \{ path = "\/sdk", features = \["vercel"\] \}$/m);
  assert.match(manifest, /^vercel_runtime = "=2.4.1"$/m);
  assert.match(manifest, /^\[workspace\]$/m);
  assert.throws(() => cargoManifest({ packages, sdk, features: ["tool/x"], runtime: "2" }), /does not list/);
});

const cargo = spawnSync("cargo", ["--version"], { stdio: "ignore" }).status === 0;

test("the build step builds the functions of the packages' library crates", { skip: !cargo && "cargo is not installed", timeout: 1_200_000 }, () => {
  const project = mkdtempSync(join(tmpdir(), "workflow-vercel-rust-"));
  mkdirSync(join(project, "src"));
  mkdirSync(join(project, "node_modules", "@eriicafes"), { recursive: true });
  symlinkSync(join(repo, "js/native"), join(project, "node_modules", "@eriicafes", "workflow-native"));
  writeFileSync(
    join(project, "Cargo.toml"),
    `[package]\nname = "orders"\nversion = "0.1.0"\nedition = "2024"\n\n[dependencies]\nworkflow = { package = "workflow-sdk-rs", path = ${JSON.stringify(join(repo, "crates", "sdk"))} }\nshipping = { path = "shipping" }\n`,
  );
  mkdirSync(join(project, "shipping", "src"), { recursive: true });
  writeFileSync(
    join(project, "shipping", "Cargo.toml"),
    `[package]\nname = "shipping"\nversion = "0.1.0"\nedition = "2024"\n\n[dependencies]\nworkflow = { package = "workflow-sdk-rs", path = ${JSON.stringify(join(repo, "crates", "sdk"))} }\n`,
  );
  writeFileSync(
    join(project, "shipping", "src", "lib.rs"),
    `#[workflow::workflow]\npub async fn ship_parcel_marker(n: u32) -> Result<u32, workflow::Error> {\n    Ok(n)\n}\n`,
  );
  writeFileSync(
    join(project, "src", "lib.rs"),
    `#[workflow::step]\nasync fn double(n: u32) -> Result<u32, workflow::Error> {\n    Ok(n * 2)\n}\n\n#[workflow::workflow]\npub async fn quadruple_marker(n: u32) -> Result<u32, workflow::Error> {\n    let n = double(n).await?;\n    double(n).await\n}\n`,
  );
  // The repository's target directory keeps the SDK's build between runs.
  const env = { ...process.env, CARGO_TARGET_DIR: join(repo, "target", "vercel-rust-test") };
  execSync(buildStep({ packages: ["orders", "shipping"], maxDuration: 60 }), { cwd: project, env, stdio: ["ignore", "ignore", "inherit"] });

  const functions = join(project, ".vercel", "output", "functions", ".well-known", "workflow", "v1");
  const flow = JSON.parse(readFileSync(join(functions, "flow.func", ".vc-config.json"), "utf8"));
  assert.equal(flow.runtime, "executable");
  assert.equal(flow.handler, "executable");
  assert.equal(flow.maxDuration, 60);
  assert.deepEqual(flow.experimentalTriggers[0].topic, "__wkf_workflow_*");
  const webhook = JSON.parse(readFileSync(join(functions, "webhook", "[token].func", ".vc-config.json"), "utf8"));
  assert.equal(webhook.experimentalTriggers, undefined);
  for (const fn of ["flow.func", join("webhook", "[token].func")]) {
    const executable = readFileSync(join(functions, fn, "executable"));
    assert.equal(executable.includes("quadruple_marker"), fn === "flow.func", `${fn} links orders' workflow`);
    assert.equal(executable.includes("ship_parcel_marker"), fn === "flow.func", `${fn} links shipping's workflow`);
  }
  assert.equal(readFileSync(join(project, ".vercel", "output", "config.json"), "utf8"), '{\n  "version": 3\n}\n');
  assert.ok(!existsSync(join(project, "target")), "the build wrote the project's own target directory");
});
