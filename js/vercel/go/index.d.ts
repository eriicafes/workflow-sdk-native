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
export declare const MODULE: string;

/** A rewrite of a Vercel project's config. */
export interface Rewrite {
  source: string;
  destination: string;
}

/** The rewrite of the Workflow SDK's webhook route to the webhook function. */
export declare const WEBHOOK_REWRITE: Rewrite;

/**
 * Returns `config` with the go-workflow build step appended to its build
 * command and the webhook's rewrite before its own, keeping everything else
 * it holds. Without a build command, the step follows the project's build
 * script, run with the package manager its lockfile names, or runs on its own
 * when there is none. A config with legacy routes, which Vercel does not
 * combine with rewrites, gets the webhook's route first instead.
 */
export declare function withWorkflow<
  Config extends { buildCommand?: string; rewrites?: unknown[]; routes?: unknown[] },
>(config?: Config, options?: WorkflowOptions): Config & { buildCommand: string };

/**
 * Returns the shell command of the build step for `options`: go-workflow's
 * `workflow vercel` command, run with `go tool` when the module's go.mod
 * lists it as a tool, and otherwise with `go run` at the version go.mod
 * requires, or from the module go.mod replaces it with.
 */
export declare function buildStep(options?: WorkflowOptions): string;

/**
 * Returns the command that runs the build script of the project in `dir`, or
 * undefined when it has none.
 */
export declare function defaultBuildCommand(dir: string): string | undefined;
