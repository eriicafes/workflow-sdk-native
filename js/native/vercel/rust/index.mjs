import { spawnSync } from "node:child_process";
import { chmodSync, copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { basename, delimiter, dirname, join, resolve } from "node:path";
import { defaultOutput, shellQuote, TRIGGER_TOPIC, withBuildStep } from "../shared.mjs";

import { cargoManifest, linkedPackages, sdkPackage, VERCEL_RUNTIME } from "./cargo.mjs";

export { defaultBuildCommand, WEBHOOK_REWRITE } from "../shared.mjs";
export { SDK_PACKAGE, VERCEL_RUNTIME } from "./cargo.mjs";

/** The target the functions run on: Vercel's x86_64 Amazon Linux 2023. */
export const TARGET = "x86_64-unknown-linux-gnu";

/** The directory, under the Build Output API directory, of the functions the build writes. */
const FUNCTIONS_PATH = join("functions", ".well-known", "workflow", "v1");

/**
 * Returns config with the Rust build step appended to its build command and
 * the webhook's rewrite before its own, keeping everything else it holds.
 * Without a build command, the step follows the project's build script, run
 * with the package manager its lockfile names, or runs on its own when there
 * is none. A config with legacy routes, which Vercel does not combine with
 * rewrites, gets the webhook's route first instead.
 *
 * @param {Record<string, unknown> & { buildCommand?: string, rewrites?: unknown[], routes?: unknown[] }} [config]
 * @param {import("./index.d.ts").WorkflowOptions} [options]
 */
export function withWorkflow(config = {}, options = {}) {
  return withBuildStep(config, buildStep(options));
}

/**
 * Returns the shell command of the build step for options, which runs
 * {@link build} with Node from the project's own install of this package.
 *
 * @param {import("./index.d.ts").WorkflowOptions} [options]
 */
export function buildStep(options = {}) {
  const args = Object.keys(options).length ? JSON.stringify(options) : "";
  const script = `const { build } = await import("@eriicafes/workflow-native/vercel/rust"); await build(${args});`;
  return `node --input-type=module -e ${shellQuote(script)}`;
}

/**
 * Builds the functions that serve the Vercel World of a deployment into its
 * Build Output API directory, after the app's own build: flow.func, the
 * Vercel Queues consumer that executes the workflows and steps of the
 * packages' library crates and of the crates they use, and
 * webhook/[token].func, which resumes webhooks.
 * It writes only those two functions, and config.json when the app's build
 * wrote none; the project's config rewrites the webhook route to the webhook
 * function.
 *
 * The functions are binaries of a crate it writes under the Cargo target
 * directory, which depends on the packages and on the Rust SDK the
 * project's lockfile resolves, so the project's files stay as they are. It
 * installs Rust with rustup when cargo is missing.
 *
 * @param {import("./index.d.ts").WorkflowOptions} [options]
 */
export async function build(options = {}) {
  const project = process.cwd();
  const dir = resolve(project, options.dir ?? ".");
  const output = options.output === undefined ? defaultOutput(project) : resolve(project, options.output);
  const maxDuration = checkMaxDuration(options.maxDuration ?? "max");
  const env = rustEnv();
  ensureCargo(env);

  const metadata = JSON.parse(run("cargo", ["metadata", "--format-version", "1"], { cwd: dir, env }));
  const packages = linkedPackages(metadata, options.packages);
  const sdk = sdkPackage(metadata, packages);

  const crate = join(metadata.target_directory, "workflow-vercel");
  mkdirSync(crate, { recursive: true });
  const lockfile = join(metadata.workspace_root, "Cargo.lock");
  const lock = existsSync(lockfile) ? readFileSync(lockfile, "utf8") : undefined;
  if (lock !== undefined) writeFileSync(join(crate, "Cargo.lock"), lock);
  else rmSync(join(crate, "Cargo.lock"), { force: true });
  const runtime = lock?.includes(`name = "${VERCEL_RUNTIME.name}"`) ? "2" : `=${VERCEL_RUNTIME.version}`;
  writeFileSync(join(crate, "Cargo.toml"), cargoManifest({ packages, sdk, features: options.features ?? [], runtime }));
  writeFileSync(join(crate, "flow.rs"), flowMain(packages.length));
  writeFileSync(join(crate, "webhook.rs"), WEBHOOK_MAIN);

  const executables = cargoBuild({ crate, cwd: dir, env: { ...env, CARGO_TARGET_DIR: metadata.target_directory } });
  const base = { runtime: "executable", handler: "executable", runtimeLanguage: "rust", architecture: "x86_64", supportsResponseStreaming: true };
  const functions = join(output, FUNCTIONS_PATH);
  writeFunction(join(functions, "flow.func"), executables.flow, {
    ...base,
    maxDuration,
    experimentalTriggers: [
      { type: "queue/v2beta", topic: TRIGGER_TOPIC, consumer: "default", retryAfterSeconds: 5, initialDelaySeconds: 0 },
    ],
  });
  writeFunction(join(functions, "webhook", "[token].func"), executables.webhook, base);
  writeConfig(output);
}



/**
 * Builds the functions' crate for {@link TARGET}, with cargo on a host of
 * that target and with cargo-zigbuild on any other, and returns the paths of
 * its executables.
 */
function cargoBuild({ crate, cwd, env }) {
  const host = /^host:\s*(\S+)/m.exec(run("rustc", ["-vV"], { cwd, env }))?.[1];
  const args = ["--release", "--message-format=json-render-diagnostics", "--manifest-path", join(crate, "Cargo.toml")];
  let command;
  if (host === TARGET) {
    command = ["build", ...args];
  } else if (spawnSync("cargo", ["zigbuild", "--version"], { cwd, env, stdio: "ignore" }).status === 0) {
    command = ["zigbuild", "--target", TARGET, ...args];
  } else {
    throw new Error(`workflow: the functions run on ${TARGET}, and this machine is ${host}; build on ${TARGET}, as Vercel's builds do, or install cargo-zigbuild`);
  }
  const result = spawnSync("cargo", command, { cwd, env, stdio: ["ignore", "pipe", "inherit"], maxBuffer: 1 << 30 });
  if (result.error) throw result.error;
  if (result.status !== 0) throw new Error(`workflow: cargo ${command[0]} of the Vercel functions failed`);
  const executables = {};
  for (const line of result.stdout.toString().split("\n")) {
    if (!line.startsWith("{")) continue;
    const message = JSON.parse(line);
    if (message.reason === "compiler-artifact" && message.executable && message.target.kind.includes("bin")) {
      executables[message.target.name] = message.executable;
    }
  }
  for (const name of ["flow", "webhook"]) {
    if (!executables[name]) throw new Error(`workflow: cargo built no ${name} executable`);
  }
  return executables;
}

/**
 * Writes a function of the Build Output API to a directory beside dir, then
 * puts it in dir's place, so a failed write leaves the function that was
 * there.
 */
function writeFunction(dir, executable, config) {
  mkdirSync(dirname(dir), { recursive: true });
  const staging = mkdtempSync(join(dirname(dir), `.${basename(dir)}-`));
  try {
    copyFileSync(executable, join(staging, "executable"));
    chmodSync(join(staging, "executable"), 0o755);
    writeFileSync(join(staging, ".vc-config.json"), `${JSON.stringify(config, null, 2)}\n`);
    chmodSync(staging, 0o755);
    rmSync(dir, { recursive: true, force: true });
    renameSync(staging, dir);
  } finally {
    rmSync(staging, { recursive: true, force: true });
  }
}

/**
 * Writes a config.json that holds only the Build Output API version to
 * output when it has none, so Vercel takes the directory as the build's
 * output, and leaves one the app's build wrote as it is.
 */
function writeConfig(output) {
  try {
    writeFileSync(join(output, "config.json"), '{\n  "version": 3\n}\n', { flag: "wx" });
  } catch (error) {
    if (error.code !== "EEXIST") throw error;
  }
}

/** Returns maxDuration when it is a positive number of seconds or "max". */
function checkMaxDuration(maxDuration) {
  if (maxDuration === "max" || (Number.isInteger(maxDuration) && maxDuration > 0)) return maxDuration;
  throw new Error(`workflow: maxDuration must be a positive number of seconds or "max", not ${JSON.stringify(maxDuration)}`);
}

/** Returns the environment of cargo, with rustup's directory on PATH. */
function rustEnv() {
  const cargoHome = process.env.CARGO_HOME ?? join(homedir(), ".cargo");
  return { ...process.env, PATH: `${join(cargoHome, "bin")}${delimiter}${process.env.PATH ?? ""}` };
}

/** Installs Rust with rustup when env has no cargo. */
function ensureCargo(env) {
  if (spawnSync("cargo", ["--version"], { env, stdio: "ignore" }).status === 0) return;
  const install = "curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal";
  const result = spawnSync("sh", ["-c", install], { env, stdio: "inherit" });
  if (result.status !== 0 || spawnSync("cargo", ["--version"], { env, stdio: "ignore" }).status !== 0) {
    throw new Error("workflow: cargo is missing, and installing Rust with rustup failed");
  }
}

/** Runs a command and returns its output, failing with its errors. */
function run(command, args, options) {
  const result = spawnSync(command, args, { ...options, stdio: ["ignore", "pipe", "pipe"], maxBuffer: 1 << 30 });
  if (result.error) throw result.error;
  if (result.status !== 0) {
    throw new Error(`workflow: ${command} ${args.join(" ")} failed:\n${result.stderr.toString()}`);
  }
  return result.stdout.toString();
}

/**
 * The main of a function that serves handler, an expression of the handler
 * built from world, and links the packages app_0 to app_{links - 1}.
 */
function functionMain(doc, handler, links = 0) {
  const uses = Array.from({ length: links }, (_, index) => `use app_${index} as _;\n`).join("");
  return `// Generated by @eriicafes/workflow-native. DO NOT EDIT.

//! ${doc}

${uses}use http_body_util::BodyExt;
use vercel_runtime::{Error, Request, ResponseBody, service_fn};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let world = workflow::worlds::vercel::VercelWorld::from_env();
    let handler = ${handler};
    vercel_runtime::run(service_fn(move |request: Request| {
        let handler = handler.clone();
        async move {
            let (parts, body) = request.into_parts();
            let body = body.collect().await?.to_bytes();
            let response = handler.handle(http::Request::from_parts(parts, body)).await;
            Ok::<_, Error>(response.map(ResponseBody::from))
        }
    }))
    .await
}
`;
}

/** The flow function's main, which links every package's workflows and steps. */
function flowMain(links) {
  return functionMain(
    "The Vercel Queues consumer that executes the deployment's workflows and steps.",
    "workflow::worlds::vercel::queue(world, workflow::Registry::registered())",
    links,
  );
}

const WEBHOOK_MAIN = functionMain("Resumes the deployment's webhooks.", "workflow::worlds::vercel::webhook(world)");
