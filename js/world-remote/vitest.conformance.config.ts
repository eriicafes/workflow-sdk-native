import { createRequire } from "node:module";
import { join } from "node:path";
import { defineConfig } from "vitest/config";

const sdk = process.env.SDK_DIR;
if (!sdk) {
	throw new Error("SDK_DIR must be a checkout of github.com/vercel/workflow");
}
// The checkout needs no install: its suites use this package's vitest, and
// the packages @workflow/world is installed with.
const own = createRequire(import.meta.url);
const world = createRequire(own.resolve("@workflow/world"));

export default defineConfig({
	resolve: {
		alias: [
			{ find: /^workflow-sdk\/(.*)\.js$/, replacement: join(sdk, "packages/world/src/test-support/$1.ts") },
			{ find: /^\.\.\/spec-version\.js$/, replacement: join(import.meta.dirname, "tests/conformance/spec-version.ts") },
			{ find: /^vitest$/, replacement: join(own.resolve("vitest/package.json"), "../dist/index.js") },
			...["ulid", "zod"].map((name) => ({ find: new RegExp(`^${name}$`), replacement: world.resolve(name) })),
		],
	},
	test: {
		include: ["tests/conformance/*.test.ts"],
		testTimeout: 30_000,
	},
});
