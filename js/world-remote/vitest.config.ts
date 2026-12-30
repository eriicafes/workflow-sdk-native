import { defineConfig } from "vitest/config";

export default defineConfig({
	test: {
		include: ["tests/*.test.ts"],
		exclude: ["**/node_modules/**"],
		// Only a test that hangs may reach these, however slow the machine is.
		testTimeout: 60_000,
		hookTimeout: 60_000,
	},
});
