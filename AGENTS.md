# AGENTS.md

Workflow SDK native is a shared runtime for the [Workflow SDK](https://workflow-sdk.dev)
(vercel/workflow): one Rust core that executes workflow runs, which the
Workflow SDK's JavaScript runtime and native SDKs (Go, Rust, Swift, and more)
all build on. Each language decides how workflows and steps are written; the
core decides how they execute. Runs store the data the Workflow SDK stores
(event shapes, payload envelope, stream names, attributes), so the SDK's web
UI and Vercel's dashboard read runs of every language.

go-workflow (`github.com/eriicafes/go-workflow`) is the first native SDK:
its runtime executes deliveries through this core, and its tests and its
run of the Workflow SDK's e2e suite check the core from Go.

## Layout

- `crates/protocol`: wire types. The World data model (IDs, events and their
  data, runs, steps, hooks, waits, queue messages, the World calls a delivery
  makes), the client calls tools and clients make (`client.rs`: lists,
  stream reads, analytics) and the worker protocol (`worker.rs`) between
  the core, its host and the language SDK. The `schema` feature derives a
  JSON Schema of the protocol, written to `spec/schema/protocol.json`.
- `crates/core`: the sans-IO replay core. It does no I/O and calls no user
  code: the host makes World calls for it and the SDK runs user code.
- `crates/world-sim`: the Workflow SDK's reference World, a port of
  `@workflow/world-sim`'s in-memory store and streamer answering the
  protocol's World and client calls, for tests and local runs. The World
  and World client vectors pin it.
- `crates/world-vercel`: a sans-IO client of Vercel's World, a port of
  `@workflow/world-vercel`'s HTTP wire answering the protocol's World
  calls (`Operation`) and client calls (`ClientOperation`), with Vercel
  Queues' requests and pushed deliveries (`queue`), run keys (`keys`) and
  region-tagged run IDs (`run_id`). It builds requests and reads
  responses; the host sends them.
- `crates/world-local`: the Workflow SDK's Local World, a port of
  `@workflow/world-local`'s storage on SQLite (`world.db` in its data
  directory, in world-local's schema and documents, so the SDK's web UI
  reads its runs). It does I/O: each write is one SQLite transaction that
  decides it as world-local does, locks and rate limits included. It
  answers client calls too, analytics (`analytics.rs`) included. The host
  holds the queue and queues the runs `LocalWorld::recovery` returns after
  a restart. The World vectors and the World Local vectors (its rate
  limits and locks, generated from world-local itself) pin it.
- `crates/sdk`: the Rust SDK (`workflow-sdk-rs`, imported as `workflow`):
  `#[workflow]` and `#[step]` functions, the worker that runs them through
  the core, devalue (`workflow::devalue`), and the `local`, `testing`,
  `vercel` (Vercel's World over reqwest, with the flow route's handler),
  `handlers` (the RPC and webhook handlers on `http` types each World
  exports, in `src/handlers`), `server` (those on axum with the stream
  routes, and the delivery executor), `remote` (`RemoteWorld`, the client
  over reqwest) and `client` features. Its examples are in `examples/`.
- `crates/sdk-macros`: the SDK's procedural macros
  (`workflow-sdk-rs-macros`).
- `crates/ffi`: the C ABI (`staticlib` and `cdylib`) for Go, Swift and other
  native hosts, with its cbindgen header in `include/`. Symbols start with
  `wfn_`.
- `crates/wasm`: the WebAssembly module for JavaScript runtimes and for Go
  through wazero. Exports start with `wfn_`.
- `go/`: the Go module Go SDKs build on
  (`github.com/eriicafes/workflow-sdk-native/go`). `go/core` runs the wasm
  module on wazero and embeds it from `go/core/wasm/core.wasm`.
  `go/protocol` holds the protocol types (`protocol_gen.go`), generated
  from the schema by `go/internal/protogen`.
- `js/`: the JavaScript package JavaScript SDKs build on
  (`@workflow/native`): the wasm module (`js/core.wasm`), its
  loader for each runtime (`module/`, chosen by the `#module` import
  conditions), the protocol's CBOR codec, the protocol types
  (`protocol.d.ts`), generated from the schema by `js/scripts/typegen.mjs`,
  and the World adapter (`world.mjs`), which answers World calls with a
  Workflow SDK World, walking the shapes `js/scripts/shapes.mjs` generates.
  Its tests are in `js/tests/`.
- `js/world-remote/`: `@workflow/world-remote`, the Workflow SDK World that
  calls a World Remote server.
- `js/vercel/`: the Vercel build steps of the native SDKs, exported from
  `@workflow/native` by language: `./vercel/go` holds `withWorkflow` for
  `vercel.ts`, which appends go-workflow's `workflow vercel` build to the
  build command and adds the webhook's rewrite, and `./vercel/rust` the
  same for the Rust SDK, whose build itself is in JavaScript
  (`vercel/rust/index.mjs`): it builds the functions as binaries of a crate
  it writes under the Cargo target directory. `vercel/shared.mjs` holds what
  both share. Their tests are `js/tests/vercel-*.test.mjs`.
- `scripts/build-wasm.sh` builds the wasm module into `go/core/wasm/` and
  `js/`, where git ignores it; releases add it. JavaScript packages use
  pnpm.
- `spec/`: the written protocol. `data-model.md` (the World data),
  `worker-protocol.md` (how a delivery executes) and `conformance.md` (the
  test vectors every core and binding runs). `spec/vectors/` holds the
  vectors, and `spec/vectors/generate/` the scripts that generate them
  from the Workflow SDK's own code, pinned to the SDK versions they read.

## Commands

```sh
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test -p workflow-sdk-rs --features client --test client_build
cargo test -p workflow-sdk-rs --features server,remote
UPDATE_SCHEMA=1 cargo test -p workflow-native-protocol --features schema --test schema
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --exclude workflow-sdk-rs
RUSTDOCFLAGS="-D warnings" cargo doc -p workflow-sdk-rs --no-deps --features testing,local,vercel,server,remote
cargo build -p workflow-native-wasm --target wasm32-unknown-unknown --release
cargo test -p workflow-native-ffi --features json,world-sim
cargo build -p workflow-native-ffi --release
cbindgen --config crates/ffi/cbindgen.toml --crate workflow-native-ffi --output crates/ffi/include/workflow_native.h
scripts/build-wasm.sh
(cd go && go generate ./... && go vet ./... && go test ./...)
(cd js && pnpm install && pnpm generate && pnpm check && pnpm test)
(cd spec/vectors/generate && pnpm install && pnpm generate)
```

CI (`.github/workflows/main.yml`) runs all of these. The JavaScript
tests in `js/tests/` also run the package in Bun and workerd, and skip a
runtime that isn't installed. `PERFORMANCE.md` has the core's measured
costs.

The crates and the JavaScript package share one version. A tag `vX.Y.Z` at
a commit where both have version `X.Y.Z` releases the core
(`.github/workflows/release.yml`): it tags the Go module `go/vX.Y.Z` on a
commit that adds its wasm module, publishes the JavaScript package to npm
(when the `NPM_TOKEN` secret is set), publishes the crates to crates.io
(when the `CARGO_REGISTRY_TOKEN` secret is set; ffi and wasm aren't
published), and publishes a GitHub release of the
module, the JavaScript package's tarball, the C header and the schema. SDKs
consume these, never build the core.

## Rules

- The core stays sans-IO: no clocks, threads, randomness, network or file
  access, and no calls into user code. Time comes in host messages,
  randomness from the run's seed, and everything else through `Effect`s and
  `Activation`s. This is what lets one core run natively, behind the C ABI
  and in WebAssembly.
- Follow the Workflow SDK's formats and behavior. When go-workflow and the SDK
  differ, the SDK wins; read its source before deciding. Changes to stored
  data need the SDK's agreement, since the SDK reads it.
- Values cross the core as bytes. SDKs serialize their values to devalue
  text (`EncodedValue`); the core wraps it in the payload envelope
  (`Payload`). Never add a language's value types to the core.
- Every protocol message round-trips through JSON and CBOR; add the type to
  `crates/protocol/tests/wire.rs` when adding one, and regenerate the
  schema and the Go host's types when changing one. Bump `PROTOCOL_VERSION`
  for an incompatible worker protocol change.
- Keep `spec/` describing the system as it is, and change it with the code.
  Open design questions go in the spec's "Open questions" sections, not in
  code comments.

## Code conventions

- Write plain doc comments that state the rule or what the code does. Every
  public item has one (`missing_docs` warns).
- Put a file's main content first and helpers at the bottom.
- Tests of a module's internals sit in its `#[cfg(test)] mod tests`; tests of
  the public wire format and behavior go in the crate's `tests/`, named after
  what they cover.
- The API is pre-1.0. Change signatures directly, without compatibility
  shims or deprecated aliases.
- `unsafe` lives only in `crates/ffi` and `crates/wasm`, with a `// SAFETY:`
  comment on each block.
