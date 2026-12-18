// The probe in workerd: bundles worker.mjs, serves it with workerd and
// prints what it measures. node probe-workerd.mjs [path to the wasm module]
import { spawn } from "node:child_process";
import { copyFileSync, mkdtempSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";

const here = fileURLToPath(new URL(".", import.meta.url));
const wasmPath = process.argv[2] ?? join(here, "../../target/wasm32-unknown-unknown/release/workflow_native_wasm.wasm");
const vectorDir = join(here, "../../spec/vectors/delivery");
const dir = mkdtempSync(join(tmpdir(), "wfn-workerd-"));

await build({ entryPoints: [join(here, "worker.mjs")], bundle: true, format: "esm", outfile: join(dir, "worker.mjs"), external: ["./core.wasm", "./vectors.json", "./bench.json"], logLevel: "error" });
copyFileSync(wasmPath, join(dir, "core.wasm"));
copyFileSync(join(here, "../../spec/vectors/bench/orchestrator-replay.json"), join(dir, "bench.json"));
writeFileSync(join(dir, "vectors.json"), JSON.stringify(readdirSync(vectorDir).sort().map((name) => JSON.parse(readFileSync(join(vectorDir, name))))));
const port = 8787 + Math.floor(Math.random() * 1000);
writeFileSync(
  join(dir, "config.capnp"),
  `using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [(name = "probe", worker = .probe)],
  sockets = [(name = "http", address = "127.0.0.1:${port}", http = (), service = "probe")],
);
const probe :Workerd.Worker = (
  modules = [
    (name = "worker.mjs", esModule = embed "worker.mjs"),
    (name = "core.wasm", wasm = embed "core.wasm"),
    (name = "vectors.json", json = embed "vectors.json"),
    (name = "bench.json", json = embed "bench.json"),
  ],
  compatibilityDate = "2025-12-01",
);
`,
);

const workerd = join(here, "node_modules/.bin/workerd");
const server = spawn(workerd, ["serve", join(dir, "config.capnp")], { stdio: ["ignore", "inherit", "inherit"] });
try {
  let response;
  for (;;) {
    try {
      response = await fetch(`http://127.0.0.1:${port}/`);
      break;
    } catch {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  }
  const result = await response.json();
  console.log(JSON.stringify(result, (_, v) => (typeof v === "number" && !Number.isInteger(v) ? Math.round(v * 100) / 100 : v), 2));
} finally {
  server.kill();
}
