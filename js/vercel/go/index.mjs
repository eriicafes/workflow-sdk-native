import { posix } from "node:path";
import { shellQuote, withBuildStep } from "../shared.mjs";

export { defaultBuildCommand, WEBHOOK_REWRITE } from "../shared.mjs";

/** The go-workflow module, whose `cmd/workflow` command the build step runs. */
export const MODULE = "github.com/eriicafes/go-workflow";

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
  return withBuildStep(config, buildStep(options));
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
