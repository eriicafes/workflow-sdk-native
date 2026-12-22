# @workflow/native

The Workflow SDK native core as a WebAssembly module, for JavaScript
runtimes: the module, a loader for Node, Bun, Deno, workerd, edge runtimes
and browsers, the worker protocol's CBOR codec, and its TypeScript types.

```js
import { decode, encode, Instance } from "@workflow/native";

const instance = await Instance.create();
const [session, first] = instance.start(encode(deliveryStart));
let next = decode(first);
// Answer each Next as spec/worker-protocol.md describes, then:
session.free();
```

An instance runs one delivery at a time. The protocol is described in
[spec/worker-protocol.md](https://github.com/eriicafes/workflow-sdk-native/blob/main/spec/worker-protocol.md).

`@workflow/native/world` answers the core's World calls with a Workflow SDK
World. `capabilities(world)` and `environment(world)` give the
`capabilities` and `environment` of the `DeliveryStart`, so a run's first
message from a client in another environment is refused. When the delivery
ends with a `Done` that carries a `refusal`, log it as an error, as the SDK's
runtime logs a refused delivery: the message is acknowledged without
running.

## Vercel build steps

`@workflow/native/vercel/go` builds a [go-workflow](https://github.com/eriicafes/go-workflow)
app's Vercel functions. `withWorkflow` appends go-workflow's `workflow vercel`
build to the build command of a `vercel.ts` config, keeping the rest of the
config:

```ts
// vercel.ts
import { withWorkflow } from "@workflow/native/vercel/go";

export const config = withWorkflow(
  { framework: "nextjs", buildCommand: "pnpm build" },
  { packages: ["./internal/..."], maxDuration: 300 },
);
```

The build command becomes `pnpm build && <the step>`, which runs
go-workflow's `workflow vercel` command with `go tool` when the module's
`go.mod` lists it as a tool, and otherwise with `go run`, at the version
`go.mod` requires or from the module it replaces go-workflow with, so the
project installs nothing else. Without a `buildCommand`, the step follows the project's `build` script,
run with the package manager its lockfile names, or runs on its own when there
is none.

After the app's build, the step writes two functions into the deployment's
Build Output API directory, `.next/output` when the Next.js adapter wrote one
and `.vercel/output` otherwise: `/.well-known/workflow/v1/flow`, the Vercel
Queues consumer that executes the workflows and steps marked with
`//workflow:` directives, and `/.well-known/workflow/v1/webhook/[token]`,
which resumes webhooks. `withWorkflow` also adds the rewrite of
`/.well-known/workflow/v1/webhook/:token` to the webhook function
(`WEBHOOK_REWRITE`) before the config's own rewrites, which Vercel applies
whatever the framework; a config with legacy `routes` gets the same route
first instead.

| Option | Meaning |
| --- | --- |
| `packages` | The Go packages whose marked functions the deployment executes, with their dependencies. Default `["./..."]`. |
| `dir` | The directory of the Go module, relative to the project. Default `.`. |
| `output` | The Build Output API directory, relative to the project. |
| `maxDuration` | The flow function's `maxDuration`, in seconds or `"max"`, the default. |
| `tags` | The build tags of the functions. |
