import { posix } from "node:path";
import { shellQuote, type VercelConfig, withBuildStep } from "../shared.js";

export { defaultBuildCommand, type Rewrite, type VercelConfig, WEBHOOK_REWRITE } from "../shared.js";

/** Options of the go-workflow build step. */
export interface WorkflowOptions {
  /**
   * The Go packages whose functions marked //use:workflow and //use:step the
   * deployment executes, with their dependencies. Default `["./..."]`.
   */
  packages?: string[];
  /** The directory of the Go module, relative to the project. Default `.`. */
  dir?: string;
  /**
   * The Build Output API directory, relative to the project. Default
   * `.next/output` when the Next.js adapter wrote one, else `.vercel/output`.
   */
  output?: string;
  /** The flow function's maxDuration, in seconds or `"max"`. Default `"max"`. */
  maxDuration?: number | "max";
  /** The build tags of the functions. */
  tags?: string[];
}

/** The go-workflow module, whose `cmd/workflow` command the build step runs. */
export const MODULE: string = "github.com/eriicafes/go-workflow";

/**
 * Returns config with the go-workflow build step appended to its build
 * command and the webhook's rewrite before its own, keeping everything else
 * it holds. Without a build command, the step follows the project's build
 * script, run with the package manager its lockfile names. When there is none,
 * it runs on its own, or throws if the config names a framework. A config with
 * legacy routes, which Vercel does not combine with rewrites, gets the
 * webhook's route first instead.
 */
export function withWorkflow<Config extends object = VercelConfig>(
  config: Config & VercelConfig = {} as Config & VercelConfig,
  options: WorkflowOptions = {},
): Config & { buildCommand: string } {
  return withBuildStep(config, buildStep(options));
}

/**
 * Returns the shell command of the build step for options: go-workflow's
 * `workflow vercel` command, run with `go tool` when the module's go.mod
 * lists it as a tool, and otherwise with `go run` at the version go.mod
 * requires, or from the module go.mod replaces it with.
 */
export function buildStep(options: WorkflowOptions = {}): string {
  const go = options.dir === undefined ? ["go"] : ["go", "-C", options.dir];
  const command = `${MODULE}/cmd/workflow`;
  const version = `{{if .Replace}}${command}{{else}}${command}@{{.Version}}{{end}}`;
  const args = ["vercel"];
  if (options.dir !== undefined) args.push("-project", posix.relative(options.dir, ".") || ".");
  if (options.output !== undefined) args.push("-output", options.output);
  if (options.maxDuration !== undefined) args.push("-max-duration", String(options.maxDuration));
  if (options.tags?.length) args.push("-tags", options.tags.join(","));
  args.push(...(options.packages ?? []));
  const sh = (...words: string[]) => words.map(shellQuote).join(" ");
  const vercel = sh(...args);
  return (
    `if ${sh(...go, "tool", "-n", command)} >/dev/null 2>&1; then ${sh(...go, "tool", command)} ${vercel}; ` +
    `else workflow=$(${sh(...go, "list", "-m", "-f", version, MODULE)}) && ${sh(...go, "run")} "$workflow" ${vercel}; fi`
  );
}
