// The package in the other runtimes its loaders serve: each plays the
// delivery vectors through the package as that runtime loads it. A runtime
// that isn't installed is skipped.
import assert from "node:assert/strict";
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const here = fileURLToPath(new URL(".", import.meta.url));
const vectorDir = join(here, "../../../spec/vectors/delivery");
const vectorCount = readdirSync(vectorDir).length;

const bun = spawnSync("bun", ["--version"]).status === 0;

test("the package runs in Bun", { skip: !bun && "bun is not installed" }, () => {
  const out = execFileSync("bun", [join(here, "runtimes/bun.mjs")], { encoding: "utf8" });
  assert.equal(out.trim(), `played ${vectorCount}, zstd`);
});

const workerd = await import("workerd").then((module) => module.default.default ?? module.default, () => undefined);

test("the package runs in workerd", { skip: !workerd && "workerd is not installed" }, async () => {
  const { build } = await import("esbuild");
  const dir = mkdtempSync(join(tmpdir(), "wfn-workerd-"));
  try {
    // Bundle as Wrangler does, with the workerd condition, leaving the
    // module and the vectors to workerd.
    await build({
      entryPoints: [join(here, "runtimes/worker.mjs")],
      bundle: true,
      format: "esm",
      conditions: ["workerd", "worker"],
      outfile: join(dir, "worker.mjs"),
      logLevel: "error",
      plugins: [
        {
          name: "embedded",
          setup(build) {
            build.onResolve({ filter: /(core\.wasm|vectors\.json)$/ }, (args) => ({
              path: `./${args.path.split("/").pop()}`,
              external: true,
            }));
          },
        },
      ],
    });
    const vectors = readdirSync(vectorDir).map((name) => JSON.parse(readFileSync(join(vectorDir, name), "utf8")));
    writeFileSync(join(dir, "vectors.json"), JSON.stringify(vectors));
    copyFileSync(join(here, "../core.wasm"), join(dir, "core.wasm"));
    const port = 18787 + Math.floor(Math.random() * 1000);
    writeFileSync(
      join(dir, "config.capnp"),
      `using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [(name = "test", worker = .worker)],
  sockets = [(name = "http", address = "127.0.0.1:${port}", http = (), service = "test")],
);
const worker :Workerd.Worker = (
  modules = [
    (name = "worker.mjs", esModule = embed "worker.mjs"),
    (name = "core.wasm", wasm = embed "core.wasm"),
    (name = "vectors.json", json = embed "vectors.json"),
  ],
  compatibilityDate = "2025-12-01",
);
`,
    );
    const server = spawn(workerd, ["serve", join(dir, "config.capnp")], { stdio: ["ignore", "ignore", "inherit"] });
    const exited = new Promise((_, reject) => server.on("exit", (code) => reject(new Error(`workerd exited with ${code}`))));
    try {
      const response = await Promise.race([fetchWhenUp(`http://127.0.0.1:${port}/`), exited]);
      const body = await response.text();
      assert.equal(response.status, 200, body);
      // workerd without nodejs_compat has no zstd: the module writes gzip.
      assert.equal(body, `played ${vectorCount}, gzip`);
    } finally {
      server.kill();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

async function fetchWhenUp(url) {
  for (let tries = 0; ; tries++) {
    try {
      return await fetch(url, { signal: AbortSignal.timeout(10_000) });
    } catch (error) {
      if (tries > 1_500) throw error;
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  }
}
