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
  stream reads, analytics), the worker protocol (`worker.rs`) between
  the core, its host and the language SDK, and the World rules' and Stores' messages
  (`rules.rs`, `store.rs`). The `schema` feature derives a
  JSON Schema of the protocol, written to `spec/schema/protocol.json`.
- `crates/protocol-macros`: the derive of the protocol's CBOR decoders
  (`cbor::Decode`), which reads the attributes of each type's serde derive.
  A type adds a table of its fields to one shared loop, which keeps the wasm
  module small.
- `crates/core`: the sans-IO replay core. It does no I/O and calls no user
  code: the host makes World calls for it and the SDK runs user code. Its
  `rules` module holds the World rules: a machine that decides what
  `events.create`, `events.createBatch` and `locks.tick` write, the
  release of an ended run (`runs.reclaim`), the deletion of a run's data
  (`runs.deleteData`) and what retention makes due for a run
  (`runs.expire`), from the records a World reads for it, and its
  `session` module the sessions that run them on a Store World: a
  delivery's own writes, and a client's in a call session
  (`spec/world-rules.md`).
  Its own ordered maps and sorts by a number are those of `ordered.rs`: each
  type a `BTreeMap` or a standard sort is used with adds about 10 KB or 4 KB
  to the wasm module.
- `crates/sdk`: the Rust SDK (`workflow-sdk-rs`, imported as `workflow`):
  `#[workflow]` and `#[step]` functions, the worker that runs them through
  the core, devalue (`workflow::devalue`), and the World trait with the
  SDK's Worlds in `workflow::worlds` (`src/worlds`), each behind its
  feature: `local` (`worlds/local`: `@workflow/world-local`'s storage on
  SQLite, in its schema and documents so the SDK's web UI reads its runs,
  a Store World whose writes the core decides, each in one transaction,
  and in a temporary directory for tests),
  `postgres` (`worlds/postgres`: `@workflow/world-postgres`'s tables on
  sqlx, a Store World, each write one transaction,
  its queue Graphile Worker jobs in world-postgres's shape through the
  `graphile_worker` crate, with lock ticks and world-postgres's run keys
  (`encryption_keys.rs`); it needs Rust 1.94, which sqlx 0.9 requires,
  and its tests run on the database `DATABASE_URL` names), `vercel` (`worlds/vercel`:
  `@workflow/world-vercel`'s HTTP wire over reqwest, Vercel Queues, run
  keys and region-tagged run IDs, with the flow route's handler) and
  `remote` (`worlds/remote`: `RemoteWorld`, over the RPC client in
  `src/rpc`). Its other features are `handlers` (on `http` types: the RPC
  server in `src/rpc` and the webhook handler each World exports, in
  `src/handlers`), `server` (on axum: `worlds::remote::serve`, the
  delivery executor, the webhook route and the `handler` of each World that
  posts deliveries to an app's flow route) and `client`.
  Its examples are in `examples/`.
- `crates/sdk-macros`: the SDK's procedural macros
  (`workflow-sdk-rs-macros`).
- `crates/ffi`: the C ABI (`staticlib` and `cdylib`) for Go, Swift and other
  native hosts, with its cbindgen header in `include/`: a delivery session
  (`wdk_delivery_*`), the host it starts on (`wdk_host_*`) and a call
  session (`wdk_call_*`). Symbols start with `wdk_`.
- `crates/wasm`: the WebAssembly module for JavaScript runtimes and for Go
  through wazero. Exports start with `wdk_`; it imports zstd from its host
  (`crates/ffi/src/host_zstd.rs`).
- `go/`: the Go module Go SDKs build on
  (`github.com/eriicafes/workflow-sdk-native/go`). `go/core` runs the wasm
  module on wazero, deliveries and call sessions
  (`Instance.StartCall`), answers its zstd imports with
  klauspost/compress, and embeds it from `go/core/wasm/core.wasm`.
  `go/protocol` holds the protocol types and their CBOR codec
  (`protocol_gen.go`), generated from the schema by `go/internal/protogen`
  over the CBOR reader and writer in `cbor.go`, without reflection.
- `js/`: a pnpm workspace with a folder for each npm package.
- `js/native/`: the package JavaScript SDKs build on
  (`@eriicafes/workflow-native`), in TypeScript that `pnpm build` compiles to
  `dist/`, which its tests in `tests/` and the vector generators read. `src/`
  holds the protocol's CBOR codec and types (`protocol.ts`, generated from the
  schema by `scripts/typegen.mjs`) and the World adapter (`world.ts`), which
  answers World calls with a Workflow SDK World. The wasm module (`core.wasm`),
  its digest and its loader for each runtime (`module/`, chosen by the
  package's import conditions) are published as they are, so bundlers see the
  loaders' imports as written.
- `js/world-remote/`: `@eriicafes/workflow-world-remote`, the Workflow SDK World that
  calls a World Remote server.
- `js/native/src/vercel/`: the Vercel build steps of the native SDKs, exported from
  `@eriicafes/workflow-native` by language: `./vercel/go` holds `withWorkflow` for
  `vercel.ts`, which appends go-workflow's `workflow vercel` build to the
  build command and adds the webhook's rewrite, and `./vercel/rust` the
  same for the Rust SDK, whose build itself is in TypeScript
  (`rust/index.ts`): it builds the functions as binaries of a crate
  it writes under the Cargo target directory. `shared.ts` holds what
  both share. Their tests are `js/native/tests/vercel-*.test.mjs`.
- `e2e/`: the Workflow SDK's e2e suite run against the Rust SDK, a package
  outside the workspace that depends on the published crates and
  `@eriicafes/workflow-world-remote`. `e2e-suite.sh` runs the suite on the SDK's
  nitro-v3 workbench app, whose World `src/main.rs` serves over World Remote,
  or with `SDK_APP=rust` on the Rust ports of its fixtures in `src/fixtures/`.
  `e2e-conformance.json` lists the fixtures ported and the tests the Rust SDK
  can't express, each with its reason.
- `scripts/build-wasm.sh` builds the wasm module into `go/core/wasm/`, for
  size, and `js/native/`, for speed, where git ignores it; releases add it. npm packages use
  pnpm.
- `package.json`, `.changeset/`: the version every crate and package shares,
  bumped by changesets. `scripts/sync-version.mjs` copies it to the crates and
  the npm packages.
- `spec/`: the written protocol. `data-model.md` (the World data),
  `worker-protocol.md` (how a delivery executes), `world-rules.md` (how a
  World decides its writes) and `conformance.md` (the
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
cargo clippy -p workflow-sdk-rs --features postgres --all-targets -- -D warnings
DATABASE_URL=postgres://... cargo test -p workflow-sdk-rs --features postgres
UPDATE_SCHEMA=1 cargo test -p workflow-sdk-rs-protocol --features schema --test schema
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --exclude workflow-sdk-rs
RUSTDOCFLAGS="-D warnings" cargo doc -p workflow-sdk-rs --no-deps --features local,vercel,server,remote,postgres
cargo build -p workflow-sdk-rs-wasm --target wasm32-unknown-unknown --release
cargo test -p workflow-sdk-rs-ffi --features json
cargo build -p workflow-sdk-rs-ffi --release
cbindgen --config crates/ffi/cbindgen.toml --crate workflow-sdk-rs-ffi --output crates/ffi/include/workflow_sdk_rs.h
scripts/build-wasm.sh
(cd go && go generate ./... && go vet ./... && go test ./...)
(cd js && pnpm install && pnpm --filter ./native generate && pnpm -r build && pnpm -r check && pnpm -r test)
(cd js/native && pnpm build)
(cd spec/vectors/generate && pnpm install && pnpm generate)
```

```sh
SDK_DIR=<vercel/workflow checkout> e2e/e2e-suite.sh prepare
SDK_DIR=<vercel/workflow checkout> SDK_APP=rust e2e/e2e-suite.sh run -t addTenWorkflow
```

The suite takes a checkout of vercel/workflow at CI's `SDK_COMMIT`, outside
this repository. `HARNESS_WORLD` is `local` or `postgres`, and arguments after
`run` go to vitest.

CI (`.github/workflows/main.yml`) runs all of these. The JavaScript
tests in `js/native/tests/` also run the package in Bun and workerd, and skip a
runtime that isn't installed.

The crates and the npm packages share the version in the root
`package.json`. While changesets are pending on `main`, CI keeps a "Version
Packages" pull request open that bumps it. Once that is merged, CI tags the
version and starts its release. `e2e/` names published versions, so raise those
by hand after a release. A tag `vX.Y.Z` at
a commit where all have version `X.Y.Z` releases the core
(`.github/workflows/release.yml`): it tags the Go module `go/vX.Y.Z` on a
commit that adds its wasm module, publishes the npm packages
and the crates to crates.io (ffi and wasm aren't published), both as a
trusted publisher over OIDC, and publishes a GitHub release of the module, the npm packages' tarballs, the C header and the schema. SDKs
consume these, never build the core.

## Rules

- The core stays sans-IO: no clocks, threads, randomness, network or file
  access, and no calls into user code. Time comes in each feed, randomness
  from the run's seed, and everything else through the actions of its turns
  and the answers the host feeds back. This is what lets one core run
  natively, behind the C ABI and in WebAssembly.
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

## Changesets

- Add a changeset (`.changeset/*.md`, for the `workflow-sdk-native` package)
  only for a change to the public API, written as one short sentence. Bug fixes
  and internal changes get none.
- Never edit `CHANGELOG.md` or the versions by hand; changesets writes them.

## Code conventions

- Write plain doc comments that state the rule or what the code does. Every
  public item has one (`missing_docs` warns).
- Don't list the packages, SDKs or Worlds that use something, in comments, docs
  or changesets. Name the thing they share, such as World Remote.
- Put a file's main content first and helpers at the bottom.
- Keep each World's folder in `crates/sdk/src/worlds` flat, and name files that
  do the same job alike: `store.rs` holds its Store. Tests too long to sit in a
  file go beside it, as `store_tests.rs`, through `#[path]`.
- Tests of a module's internals sit in its `#[cfg(test)] mod tests`; tests of
  the public wire format and behavior go in the crate's `tests/`, named after
  what they cover.
- The API is pre-1.0. Change signatures directly, without compatibility
  shims or deprecated aliases.
- `unsafe` lives only in `crates/ffi` and `crates/wasm`, with a `// SAFETY:`
  comment on each block.
