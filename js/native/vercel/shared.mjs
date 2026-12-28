import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";

/** The rewrite of the Workflow SDK's webhook route to the webhook function. */
export const WEBHOOK_REWRITE = {
  source: "/.well-known/workflow/v1/webhook/:token",
  destination: "/.well-known/workflow/v1/webhook/[token]",
};

/** The Vercel Queues topics the flow function consumes: every workflow queue's. */
export const TRIGGER_TOPIC = "__wkf_workflow_*";

/**
 * Returns config with step appended to its build command and the webhook's
 * rewrite before its own, keeping everything else it holds. Without a build
 * command, the step follows the project's build script, or runs on its own
 * when there is none. A config with legacy routes, which Vercel does not
 * combine with rewrites, gets the webhook's route first instead.
 *
 * @param {Record<string, unknown> & { buildCommand?: string, rewrites?: unknown[], routes?: unknown[] }} config
 * @param {string} step
 */
export function withBuildStep(config, step) {
  const build = config.buildCommand ?? defaultBuildCommand(process.cwd());
  const routing = config.routes
    ? { routes: [{ src: "^/\\.well-known/workflow/v1/webhook/([^/]+)$", dest: WEBHOOK_REWRITE.destination }, ...config.routes] }
    : { rewrites: [WEBHOOK_REWRITE, ...(config.rewrites ?? [])] };
  return { ...config, ...routing, buildCommand: build ? `${build} && ${step}` : step };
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

/**
 * Returns the Build Output API directory of the project in dir: the one the
 * Next.js adapter wrote, or .vercel/output.
 *
 * @param {string} dir
 */
export function defaultOutput(dir) {
  return existsSync(join(dir, ".next", "output", "config.json")) ? join(dir, ".next", "output") : join(dir, ".vercel", "output");
}

/** Quotes arg for a POSIX shell when it needs it. */
export function shellQuote(arg) {
  return /^[\w@%+=:,./-]+$/.test(arg) ? arg : `'${arg.replaceAll("'", `'\\''`)}'`;
}
