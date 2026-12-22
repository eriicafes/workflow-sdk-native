import { existsSync, readFileSync } from "node:fs";
import { join, posix } from "node:path";

/** The go-workflow module, whose `cmd/workflow` command the build step runs. */
export const MODULE = "github.com/eriicafes/go-workflow";

/** The rewrite of the Workflow SDK's webhook route to the webhook function. */
export const WEBHOOK_REWRITE = {
  source: "/.well-known/workflow/v1/webhook/:token",
  destination: "/.well-known/workflow/v1/webhook/[token]",
};

/**
 * Returns config with the go-workflow build step appended to its build
 * command and the webhook's rewrite before its own, keeping everything else
 * it holds. Without a build command, the step follows the project's build
 * script, run with the package manager its lockfile names, or runs on its own
 * when there is none. A config with legacy routes, which Vercel does not
 * combine with rewrites, gets the webhook's route first instead.
 *
 * @param {Record<string, unknown> & { buildCommand?: string, rewrites?: unknown[], routes?: unknown[] }} [config]
 * @param {import("./index.d.ts").WorkflowOptions} [options]
 */
export function withWorkflow(config = {}, options = {}) {
  const step = buildStep(options);
  const build = config.buildCommand ?? defaultBuildCommand(process.cwd());
  const routing = config.routes
    ? { routes: [{ src: "^/\\.well-known/workflow/v1/webhook/([^/]+)$", dest: WEBHOOK_REWRITE.destination }, ...config.routes] }
    : { rewrites: [WEBHOOK_REWRITE, ...(config.rewrites ?? [])] };
  return { ...config, ...routing, buildCommand: build ? `${build} && ${step}` : step };
}

/**
 * Returns the shell command of the build step for options: go-workflow's
 * `workflow vercel` command, run with `go tool` when the module's go.mod
 * lists it as a tool, and otherwise with `go run` at the version go.mod
 * requires, or from the module go.mod replaces it with.
 *
 * @param {import("./index.d.ts").WorkflowOptions} [options]
 */
export function buildStep(options = {}) {
  const go = options.dir === undefined ? ["go"] : ["go", "-C", options.dir];
  const command = `${MODULE}/cmd/workflow`;
  const version = `{{if .Replace}}${command}{{else}}${command}@{{.Version}}{{end}}`;
  const args = ["vercel"];
  if (options.dir !== undefined) args.push("-project", posix.relative(options.dir, ".") || ".");
  if (options.output !== undefined) args.push("-output", options.output);
  if (options.maxDuration !== undefined) args.push("-max-duration", String(options.maxDuration));
  if (options.tags?.length) args.push("-tags", options.tags.join(","));
  args.push(...(options.packages ?? []));
  const sh = (...words) => words.map(shellQuote).join(" ");
  const vercel = sh(...args);
  return (
    `if ${sh(...go, "tool", "-n", command)} >/dev/null 2>&1; then ${sh(...go, "tool", command)} ${vercel}; ` +
    `else workflow=$(${sh(...go, "list", "-m", "-f", version, MODULE)}) && ${sh(...go, "run")} "$workflow" ${vercel}; fi`
  );
}

/**
 * Returns the command that runs the build script of the project in dir, or
 * undefined when it has none.
 *
 * @param {string} dir
 */
export function defaultBuildCommand(dir) {
  const path = join(dir, "package.json");
  if (!existsSync(path)) return undefined;
  const scripts = JSON.parse(readFileSync(path, "utf8")).scripts ?? {};
  if (typeof scripts.build !== "string") return undefined;
  const has = (name) => existsSync(join(dir, name));
  if (has("pnpm-lock.yaml")) return "pnpm run build";
  if (has("yarn.lock")) return "yarn run build";
  if (has("bun.lock") || has("bun.lockb")) return "bun run build";
  return "npm run build";
}

function shellQuote(arg) {
  return /^[\w@%+=:,./-]+$/.test(arg) ? arg : `'${arg.replaceAll("'", `'\\''`)}'`;
}
