# @eriicafes/workflow-native

The Workflow SDK native core as a WebAssembly module, for JavaScript
runtimes: the module, a loader for Node, Bun, Deno, workerd, edge runtimes
and browsers, the worker protocol's CBOR codec, and its TypeScript types.

```js
import { decode, encode, Host, Instance } from "@eriicafes/workflow-native";
import { loadModule } from "@eriicafes/workflow-native/module";
import { describeWorld } from "@eriicafes/workflow-native/world";

const instance = await Instance.create(await loadModule());
const host = new Host({ ...describeWorld(world), registry });
const [session, first] = instance.start(host, encode(deliveryStart));
let turn = decode(first);
// Carry out each turn and feed its answers as spec/worker-protocol.md
// describes (turn = decode(session.feed(encode(feed)))), then:
session.free();
```

`@eriicafes/workflow-native/module` loads the packaged module, and a bundler that
follows it emits a copy of `core.wasm`. A program that ships the file itself
passes its own compiled module instead: `@eriicafes/workflow-native/core.wasm` is the
file, `CORE_DIGEST` of `@eriicafes/workflow-native/digest` its SHA-256 digest, and
`precompiledModule` of `@eriicafes/workflow-native/precompiled` the module in workerd
and edge runtimes, which can't compile one from bytes, and undefined
elsewhere.

An instance runs any number of deliveries, each on a session of its own.
`InstancePool` shares instances between a process's sessions. The module
compresses and decompresses payloads with `node:zlib`'s zstd at level 3, as the Workflow SDK does, where
the runtime has it (Node from 22.15, Bun, Deno). In runtimes without it,
such as workerd and browsers, the module writes payloads with gzip, as the
SDK does there, and opens zstd payloads with its own decoder. The protocol
is described in
[spec/worker-protocol.md](https://github.com/eriicafes/workflow-sdk-native/blob/main/spec/worker-protocol.md).

`@eriicafes/workflow-native/world` answers the core's World calls with a Workflow SDK
World, handing the core the World's values as they are. `describeWorld(world)`
gives the `capabilities`, `specVersion`, `methods` and `environment` of the
`Host`, and no `maxQueueDelayMs`, as the SDK's Worlds declare no
queue limit, so a run's first
message from a client in another environment is refused. When the delivery
ends with a `Done` that carries a `refusal`, log it as an error, as the SDK's
runtime logs a refused delivery: the message is acknowledged without
running.

## Vercel build steps

`@eriicafes/workflow-native/vercel/go` and `@eriicafes/workflow-native/vercel/rust` build a
native SDK app's Vercel functions. `withWorkflow` appends the build to the
build command of a `vercel.ts` config, keeping the rest of the config:

```ts
// vercel.ts
import { withWorkflow } from "@eriicafes/workflow-native/vercel/go";

export const config = withWorkflow(
  { framework: "nextjs", buildCommand: "pnpm build" },
  { packages: ["./internal/..."], maxDuration: 300 },
);
```

The build command becomes `pnpm build && <the step>`. `withWorkflow` does not
discover a framework's build command. Without a `buildCommand`, the step
follows the project's `build` script, run with the package manager its
lockfile names. When there is no such script, a config with a `framework` is
an error, and any other runs the step on its own.

After the app's build, the step writes two functions into the deployment's
Build Output API directory, `.next/output` when the Next.js adapter wrote one
and `.vercel/output` otherwise: `/.well-known/workflow/v1/flow`, the Vercel
Queues consumer that executes the app's workflows and steps, and
`/.well-known/workflow/v1/webhook/[token]`, which resumes webhooks. It writes
`config.json` there when the app's build wrote none. `withWorkflow` also adds
the rewrite of `/.well-known/workflow/v1/webhook/:token` to the webhook
function (`WEBHOOK_REWRITE`) before the config's own rewrites, which Vercel
applies whatever the framework; a config with legacy `routes` gets the same
route first instead.

The flow function's trigger consumes the queues of the namespace
`WORKFLOW_QUEUE_NAMESPACE` names, so set the variable for the project's builds
as well as its functions.

### Go

The Go step runs go-workflow's `workflow vercel` command with `go tool` when
the module's `go.mod` lists it as a tool, and otherwise with `go run`, at the
version `go.mod` requires or from the module it replaces go-workflow with, so
the project installs nothing else. The flow function executes the functions
marked `//use:workflow` and `//use:step`.

| Option | Meaning |
| --- | --- |
| `packages` | The Go packages whose marked functions the deployment executes, with their dependencies. Default `["./..."]`. |
| `dir` | The directory of the Go module, relative to the project. Default `.`. |
| `output` | The Build Output API directory, relative to the project. |
| `maxDuration` | The flow function's `maxDuration`, in seconds or `"max"`, the default. |
| `tags` | The build tags of the functions. |

### Rust

```ts
// vercel.ts
import { withWorkflow } from "@eriicafes/workflow-native/vercel/rust";

export const config = withWorkflow({}, { packages: ["orders", "shipping"] });
```

The Rust step runs `build` from this package with Node. The flow function
executes the `#[workflow]` and `#[step]` functions that are linked into it:
those of the library crates of `packages`, the root package by default, and
those of every crate their code uses. Rust links a dependency only when code
names it, so a crate that is only listed in `Cargo.toml` is left out with its
workflows; list it in `packages`. Workflows in a binary, such as
`src/main.rs`, are never linked. The functions are the binaries of a crate
the step writes in the Cargo target directory, which depends on the packages,
on the Rust SDK at the version and source the
project's lockfile resolves, and on `vercel_runtime`, which serves them on
Vercel's `executable` runtime, so the project's own files stay as they are.
The crate builds with a copy of the project's `Cargo.lock` and the release
profile; the workspace's `[patch]` and `[profile]` tables don't apply to it.

The functions run on `x86_64-unknown-linux-gnu`, as Vercel's builds do. On
another host the step builds with `cargo zigbuild` when cargo-zigbuild is
installed, and fails otherwise. When the build machine has no cargo, the step
installs Rust with rustup, as Vercel's own Rust builder does.

| Option | Meaning |
| --- | --- |
| `packages` | The packages whose libraries hold the workflows and steps: workspace members, or packages the project depends on. Default: the workspace's root package. |
| `features` | The features to build the packages with: a feature of every package, or `package/feature` for one. |
| `dir` | The directory of the Cargo project, relative to the project. Default `.`. |
| `output` | The Build Output API directory, relative to the project. |
| `maxDuration` | The flow function's `maxDuration`, in seconds or `"max"`, the default. |
