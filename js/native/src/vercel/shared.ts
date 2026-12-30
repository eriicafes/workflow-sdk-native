import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";

/** The fields of a Vercel project's config that the build step reads. */
export interface VercelConfig {
  buildCommand?: string | null;
  framework?: string | null;
  rewrites?: unknown[];
  routes?: unknown[];
}

/** A rewrite of a Vercel project's config. */
export interface Rewrite {
  source: string;
  destination: string;
}

/** The rewrite of the Workflow SDK's webhook route to the webhook function. */
export const WEBHOOK_REWRITE: Rewrite = {
  source: "/.well-known/workflow/v1/webhook/:token",
  destination: "/.well-known/workflow/v1/webhook/[token]",
};

/**
 * Returns the Vercel Queues topics the flow function consumes: every workflow
 * queue's, under the namespace WORKFLOW_QUEUE_NAMESPACE names. Throws for one
 * that is not lowercase alphanumeric starting with a letter.
 */
export function triggerTopic(): string {
  const namespace = process.env.WORKFLOW_QUEUE_NAMESPACE;
  if (!namespace) return "__wkf_workflow_*";
  if (!/^[a-z][a-z0-9]*$/.test(namespace)) {
    throw new Error(`workflow: WORKFLOW_QUEUE_NAMESPACE must be lowercase alphanumeric, starting with a letter, not ${JSON.stringify(namespace)}`);
  }
  return `__${namespace}_wkf_workflow_*`;
}

/**
 * Returns config with step appended to its build command and the webhook's
 * rewrite before its own, keeping everything else it holds. Without a build
 * command, the step follows the project's build script. When there is none, it
 * runs on its own, or throws if the config names a framework, whose build
 * would be left out. A config with legacy routes, which Vercel does not
 * combine with rewrites, gets the webhook's route first instead.
 */
export function withBuildStep<Config extends object>(config: Config & VercelConfig, step: string): Config & { buildCommand: string } {
  const build = config.buildCommand ?? defaultBuildCommand(process.cwd());
  if (build === undefined && config.framework) {
    throw new Error(
      `withWorkflow: no build command for the ${config.framework} app: set buildCommand, or add a build script to package.json`,
    );
  }
  const routing = config.routes
    ? { routes: [{ src: "^/\\.well-known/workflow/v1/webhook/([^/]+)$", dest: WEBHOOK_REWRITE.destination }, ...config.routes] }
    : { rewrites: [WEBHOOK_REWRITE, ...(config.rewrites ?? [])] };
  return { ...config, ...routing, buildCommand: build ? `${build} && ${step}` : step };
}

/**
 * Returns the command that runs the build script of the project in dir, or
 * undefined when it has none.
 */
export function defaultBuildCommand(dir: string): string | undefined {
  const path = join(dir, "package.json");
  if (!existsSync(path)) return undefined;
  const scripts = JSON.parse(readFileSync(path, "utf8")).scripts ?? {};
  if (typeof scripts.build !== "string") return undefined;
  const has = (name: string) => existsSync(join(dir, name));
  if (has("pnpm-lock.yaml")) return "pnpm run build";
  if (has("yarn.lock")) return "yarn run build";
  if (has("bun.lock") || has("bun.lockb")) return "bun run build";
  return "npm run build";
}

/**
 * Returns the Build Output API directory of the project in dir: the one the
 * Next.js adapter wrote, or .vercel/output.
 */
export function defaultOutput(dir: string): string {
  return existsSync(join(dir, ".next", "output", "config.json")) ? join(dir, ".next", "output") : join(dir, ".vercel", "output");
}

/** Quotes arg for a POSIX shell when it needs it. */
export function shellQuote(arg: string): string {
  return /^[\w@%+=:,./-]+$/.test(arg) ? arg : `'${arg.replaceAll("'", `'\\''`)}'`;
}
