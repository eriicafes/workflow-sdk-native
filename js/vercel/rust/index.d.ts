/** Options of the Rust build step. */
export interface WorkflowOptions {
  /**
   * The packages whose library crates hold the workflows and steps the
   * deployment executes: workspace members, or packages the project depends
   * on. The functions link each of them, and the crates each one uses.
   * Default: the workspace's root package.
   */
  packages?: string[];
  /**
   * The features to build the packages with: a feature of every package, or,
   * written `package/feature`, of that package.
   */
  features?: string[];
  /** The directory of the Cargo project, relative to the project. Default `.`. */
  dir?: string;
  /**
   * The Build Output API directory, relative to the project. Default
   * `.next/output` when the Next.js adapter wrote one, else `.vercel/output`.
   */
  output?: string;
  /** The flow function's maxDuration, in seconds or `"max"`. Default `"max"`. */
  maxDuration?: number | "max";
}

/** The Rust SDK's package, which the functions serve their handlers with. */
export declare const SDK_PACKAGE: string;

/**
 * Vercel's Rust runtime crate, which the functions serve their handlers
 * through, and the version a build adds when the project's lockfile holds
 * none.
 */
export declare const VERCEL_RUNTIME: { name: string; version: string };

/** The target the functions run on: Vercel's x86_64 Amazon Linux 2023. */
export declare const TARGET: string;

/** A rewrite of a Vercel project's config. */
export interface Rewrite {
  source: string;
  destination: string;
}

/** The rewrite of the Workflow SDK's webhook route to the webhook function. */
export declare const WEBHOOK_REWRITE: Rewrite;

/**
 * Returns `config` with the Rust build step appended to its build command
 * and the webhook's rewrite before its own, keeping everything else it
 * holds. Without a build command, the step follows the project's build
 * script, run with the package manager its lockfile names, or runs on its
 * own when there is none. A config with legacy routes, which Vercel does not
 * combine with rewrites, gets the webhook's route first instead.
 */
export declare function withWorkflow<
  Config extends { buildCommand?: string; rewrites?: unknown[]; routes?: unknown[] },
>(config?: Config, options?: WorkflowOptions): Config & { buildCommand: string };

/**
 * Returns the shell command of the build step for `options`, which runs
 * {@link build} with Node from the project's own install of this package.
 */
export declare function buildStep(options?: WorkflowOptions): string;

/**
 * Builds the functions that serve the Vercel World of a deployment into its
 * Build Output API directory, after the app's own build: `flow.func`, the
 * Vercel Queues consumer that executes the workflows and steps of the
 * packages' library crates and of the crates they use, and
 * `webhook/[token].func`, which resumes
 * webhooks. It writes only those two functions, and `config.json` when the
 * app's build wrote none.
 *
 * The functions are binaries of a crate it writes under the Cargo target
 * directory, which depends on the packages and on the Rust SDK the
 * project's lockfile resolves, so the project's files stay as they are. It
 * installs Rust with rustup when cargo is missing.
 */
export declare function build(options?: WorkflowOptions): Promise<void>;

/**
 * Returns the command that runs the build script of the project in `dir`, or
 * undefined when it has none.
 */
export declare function defaultBuildCommand(dir: string): string | undefined;
