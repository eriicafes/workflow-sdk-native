// The built package in Bun and workerd: each constructs a RemoteWorld with a
// fake fetch, makes a call and answers a delivery. A runtime that isn't
// installed is skipped.
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { beforeAll, expect, test } from "vitest";

const here = fileURLToPath(new URL(".", import.meta.url));
const bun = spawnSync("bun", ["--version"]).status === 0;
// workerd's package exports the path of its binary, and has no types.
const workerdModule = "workerd";
const workerd: string | undefined = await import(workerdModule).then(
	(module: { default: string | { default: string } }) => (typeof module.default === "string" ? module.default : module.default.default),
	() => undefined,
);

beforeAll(() => {
	if (!existsSync(join(here, "../dist/index.mjs"))) {
		throw new Error("build the package before its runtime tests");
	}
});

test.skipIf(!bun)("the package runs in Bun", () => {
	const out = execFileSync("bun", [join(here, "runtimes/bun.mjs")], { encoding: "utf8" });
	expect(out.trim()).toBe("ok");
});

test.skipIf(!workerd)("the package runs in workerd", { timeout: 60_000 }, async () => {
	const { build } = await import("esbuild");
	const dir = mkdtempSync(join(tmpdir(), "world-remote-workerd-"));
	try {
		// Bundle as Wrangler does, with its conditions.
		await build({
			entryPoints: [join(here, "runtimes/worker.mjs")],
			bundle: true,
			format: "esm",
			platform: "neutral",
			mainFields: ["browser", "module", "main"],
			conditions: ["workerd", "worker", "browser"],
			outfile: join(dir, "worker.mjs"),
			logLevel: "error",
		});
		const port = 19787 + Math.floor(Math.random() * 1000);
		writeFileSync(
			join(dir, "config.capnp"),
			`using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [(name = "test", worker = .worker)],
  sockets = [(name = "http", address = "127.0.0.1:${port}", http = (), service = "test")],
);
const worker :Workerd.Worker = (
  modules = [(name = "worker.mjs", esModule = embed "worker.mjs")],
  compatibilityDate = "2025-12-01",
);
`,
		);
		const server = spawn(workerd!, ["serve", join(dir, "config.capnp")], { stdio: ["ignore", "ignore", "inherit"] });
		const exited = new Promise<never>((_, reject) => server.on("exit", (code) => reject(new Error(`workerd exited with ${code}`))));
		try {
			const response = await Promise.race([fetchWhenUp(`http://127.0.0.1:${port}/`), exited]);
			const body = await response.text();
			expect(response.status, body).toBe(200);
			expect(body).toBe("ok");
		} finally {
			server.kill();
		}
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
});

async function fetchWhenUp(url: string): Promise<Response> {
	for (let tries = 0; ; tries++) {
		try {
			return await fetch(url, { signal: AbortSignal.timeout(10_000) });
		} catch (error) {
			if (tries > 1_500) throw error;
			await new Promise((resolve) => setTimeout(resolve, 20));
		}
	}
}
