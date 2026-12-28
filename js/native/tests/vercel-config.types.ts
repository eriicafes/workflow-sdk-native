// Type-checked by pnpm check, and never run: the configs withWorkflow accepts.
import type { VercelConfig } from "@vercel/config/v1/types";
import { withWorkflow as withGo } from "../src/vercel/go/index.js";
import { withWorkflow as withRust } from "../src/vercel/rust/index.js";

declare const project: VercelConfig;

for (const withWorkflow of [withGo, withRust]) {
  withWorkflow();
  withWorkflow({ framework: "nextjs" });
  withWorkflow({ crons: [{ path: "/", schedule: "* * * * *" }] });
  withWorkflow({ buildCommand: null });
  const config: VercelConfig & { buildCommand: string } = withWorkflow(project);
  void config;
  // @ts-expect-error A build command is a string.
  withWorkflow({ buildCommand: 1 });
}
