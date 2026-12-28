import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { buildStep, defaultBuildCommand, MODULE, WEBHOOK_REWRITE, withWorkflow } from "@eriicafes/workflow-native/vercel/go";

test("withWorkflow appends the build step and keeps the config", () => {
  const config = withWorkflow(
    { framework: "nextjs", buildCommand: "pnpm build", headers: [{ source: "/" }] },
    { packages: ["./internal/..."], maxDuration: 300, tags: ["prod", "vercel"], dir: "api" },
  );
  assert.deepEqual(config, {
    framework: "nextjs",
    headers: [{ source: "/" }],
    rewrites: [WEBHOOK_REWRITE],
    buildCommand: `pnpm build && ${buildStep({ packages: ["./internal/..."], maxDuration: 300, tags: ["prod", "vercel"], dir: "api" })}`,
  });
});

test("the build step runs go-workflow as a tool, or at the version go.mod requires", () => {
  const command = `${MODULE}/cmd/workflow`;
  const list = `'{{if .Replace}}${command}{{else}}${command}@{{.Version}}{{end}}' ${MODULE}`;
  assert.equal(
    buildStep(),
    `if go tool -n ${command} >/dev/null 2>&1; then go tool ${command} vercel; ` +
      `else workflow=$(go list -m -f ${list}) && go run "$workflow" vercel; fi`,
  );
  const args = `vercel -project ../.. -output 'out dir/it'\\''s' -max-duration max -tags prod,vercel ./...`;
  assert.equal(
    buildStep({ dir: "services/api", output: "out dir/it's", maxDuration: "max", tags: ["prod", "vercel"], packages: ["./..."] }),
    `if go -C services/api tool -n ${command} >/dev/null 2>&1; then go -C services/api tool ${command} ${args}; ` +
      `else workflow=$(go -C services/api list -m -f ${list}) && go -C services/api run "$workflow" ${args}; fi`,
  );
});

test("withWorkflow routes the webhook before the project's own rewrites or routes", () => {
  const own = { source: "/(.*)", destination: "/" };
  assert.deepEqual(withWorkflow({ buildCommand: "b", rewrites: [own] }).rewrites, [WEBHOOK_REWRITE, own]);
  const config = withWorkflow({ buildCommand: "b", routes: [{ handle: "filesystem" }] });
  assert.equal(config.rewrites, undefined);
  assert.deepEqual(config.routes, [
    { src: "^/\\.well-known/workflow/v1/webhook/([^/]+)$", dest: "/.well-known/workflow/v1/webhook/[token]" },
    { handle: "filesystem" },
  ]);
  assert.ok(new RegExp(config.routes[0].src).test("/.well-known/workflow/v1/webhook/abc"));
});

test("withWorkflow follows the project's build script", () => {
  const dir = mkdtempSync(join(tmpdir(), "workflow-vercel-"));
  assert.equal(defaultBuildCommand(dir), undefined);
  writeFileSync(join(dir, "package.json"), JSON.stringify({ scripts: { dev: "next dev" } }));
  assert.equal(defaultBuildCommand(dir), undefined);
  writeFileSync(join(dir, "package.json"), JSON.stringify({ scripts: { build: "next build" } }));
  assert.equal(defaultBuildCommand(dir), "npm run build");
  writeFileSync(join(dir, "pnpm-lock.yaml"), "");
  assert.equal(defaultBuildCommand(dir), "pnpm run build");

  const cwd = process.cwd();
  process.chdir(dir);
  try {
    assert.equal(withWorkflow().buildCommand, `pnpm run build && ${buildStep()}`);
  } finally {
    process.chdir(cwd);
  }
});

test("withWorkflow refuses a framework without a build command", () => {
  const cwd = process.cwd();
  process.chdir(mkdtempSync(join(tmpdir(), "workflow-vercel-")));
  try {
    assert.throws(() => withWorkflow({ framework: "nextjs" }), /no build command for the nextjs app/);
    assert.throws(() => withWorkflow({ framework: "nextjs", buildCommand: null }), /no build command/);
    assert.equal(withWorkflow({ framework: "nextjs", buildCommand: "next build" }).buildCommand, `next build && ${buildStep()}`);
    assert.equal(withWorkflow({ framework: null }).buildCommand, buildStep());
    writeFileSync("package.json", JSON.stringify({ scripts: { build: "next build" } }));
    assert.equal(withWorkflow({ framework: "nextjs", buildCommand: null }).buildCommand, `npm run build && ${buildStep()}`);
  } finally {
    process.chdir(cwd);
  }
});
