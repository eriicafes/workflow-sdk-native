# Workflow SDK native

A shared runtime for the [Workflow SDK](https://workflow-sdk.dev): one Rust
core that executes durable workflow runs, used by the Workflow SDK's
JavaScript runtime and by native SDKs in Go, Rust, Swift and more.

Each language keeps its own way of writing workflows and steps. The core gives
every language the same execution: the same event log, the same replay rules,
retries, timers and hooks, and the same stored data, so runs of every language
show up in the Workflow SDK's tooling.

> Status: pre-1.0. The core runs go-workflow and the Rust SDK; the protocol
> may still change between releases.

## How it fits together

```text
  workflow and step code (JS, Go, Rust, Swift, ...)
        │  commands ▲ activations
        ▼           │
  language SDK ── values ⇄ devalue text
        │
  host binding ── makes World calls for the core
        │  effects ▲ results
        ▼          │
  core (Rust, sans-IO) ── replay, IDs, retries, timers, hooks, envelopes
        │
  World (storage, queue, streams) ── local, Postgres, AWS, Vercel, ...
```

The core ships as a Rust crate, a C library (`crates/ffi`, header in
`crates/ffi/include/workflow_native.h`) and a WebAssembly module
(`crates/wasm`).

## World Remote

A World in any language can be served over HTTP with the world-remote
protocol (`spec/world-remote.md`), and `@workflow/world-remote`
(`js/world-remote`) is the Workflow SDK World that calls it. The SDK's web
UI, CLI and JavaScript apps use it to read and run another process's runs:

```sh
export WORKFLOW_TARGET_WORLD=@workflow/world-remote
export WORKFLOW_REMOTE_URL=http://localhost:8080/v1/workflow
export WORKFLOW_REMOTE_TOKEN=... # when the server requires one
npx workflow web
```

### In Rust

A process plays one or more of three roles: the World, which stores runs
and queues their deliveries; the executor, which runs the deliveries; and
the client, which starts runs and reads them. In one process all three are
in-process calls. With World Remote, an app keeps the client, and the
executor if it runs the workflows, and reaches the World over HTTP, such as
when it can't hold the World's credentials or libraries.

The `server` feature serves any Rust World over World Remote.
`workflow::server::handler` returns an axum `Router` to mount under a
prefix, protected by a token, by middleware, or both. A World whose
workflows run in the app executes its deliveries with a `RemoteExecutor`,
which posts each one to the app's flow route:

```rust
use workflow::server::{self, Manifest, Options, RemoteExecutor};

let flow = "http://localhost:3000/.well-known/workflow/v1/flow";
let world = workflow::local::LocalWorld::open_default(RemoteExecutor::new(flow, Some(token.clone())))?;
let options = Options {
    token: Some(token),
    manifest: Some(Manifest::linked()),
    ..Options::default()
};
let app = axum::Router::new().nest("/v1/workflow", server::handler(world, options));
axum::serve(tokio::net::TcpListener::bind("0.0.0.0:8080").await?, app).await?;
```

The flow route can also be a closure of the deployment a delivery is
addressed to, such as `|deployment: &str| Ok(format!("https://{deployment}.app.example.com/.well-known/workflow/v1/flow"))`,
with the World declaring deployment affinity, as the Local World does with
`Config::deployment_affinity`, so each run stays on the deployment that
started it.

The `remote` feature is the app's side. `RemoteWorld` is the client:
`RemoteWorld::connect` takes a `Config` with the server's URL, a token,
headers, an HTTP client and the app's deployment, and
`RemoteWorld::from_env()` reads `WORKFLOW_REMOTE_URL`,
`WORKFLOW_REMOTE_TOKEN` and `WORKFLOW_REMOTE_DEPLOYMENT_ID`. An app that
also executes serves its flow route with `workflow::remote::queue`, which
requires the World's token unless `authorize` decides instead:

```rust
let world = workflow::remote::RemoteWorld::from_env().await?;
let flow = workflow::remote::queue(world.clone(), workflow::Runners::linked());
// In the flow route, with the request as `http::Request<bytes::Bytes>`:
let response = flow.handle(request).await;
```

See `crates/sdk/examples/remote.rs`.

## The Rust SDK

`crates/sdk` is the Workflow SDK for Rust (`workflow-sdk-rs`, used as
`workflow`):

```sh
cargo add workflow-sdk-rs --features local
cargo add tokio --features macros,rt-multi-thread
```

```rust
use std::time::Duration;
use workflow::{step, workflow, Runners};

#[step(max_retries = 5)]
async fn charge(order_id: String, cents: u64) -> Result<String, workflow::Error> {
    Ok(format!("{order_id}: charged {cents}"))
}

#[workflow]
async fn place_order(order_id: String, cents: u64) -> Result<String, workflow::Error> {
    let receipt = charge(order_id, cents).await?;
    workflow::sleep(Duration::from_secs(60)).await;
    Ok(receipt)
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    let world = workflow::local::LocalWorld::open_default(Runners::linked())?;
    let run = place_order.start("order_1".into(), 4200).await?;
    println!("{}", run.result().await?);
    Ok(())
}
```

Steps stay regular functions: called outside a workflow they run their
body. Workflows and steps are found at link time, and named
`workflow//<module>//<function>` and `step//<module>//<function>`. The
`local` feature is the Workflow SDK's Local World, which stores runs in
SQLite where the SDK's CLI and web UI read them, and `testing` runs it in a
temporary directory for tests. `workflow::rate_limit`, `workflow::lock` and
`workflow::with_lock` are the SDK's `experimental_rateLimit()` and
`experimental_lock()`; a lock slot is released when dropped. See
`crates/sdk/examples/`.

### On Vercel

The `vercel` feature runs workflows on Vercel as `@workflow/world-vercel`
does: runs are stored by Vercel's workflow API and their messages carried by
Vercel Queues, which pushes each one to the deployment's flow route,
`/.well-known/workflow/v1/flow`. `VercelWorld::from_env` reads the
deployment, project, region, OIDC token and deployment key from the
variables Vercel sets. Serve the route, and add its `queue/v2beta` trigger
to `vercel.json`, with the handler `workflow::vercel::queue` returns, which
takes and returns `http` types, from any framework:

```rust
let world = workflow::vercel::VercelWorld::from_env();
let flow = workflow::vercel::queue(world.clone(), workflow::Runners::linked());
// In the flow route, with the request as `http::Request<bytes::Bytes>`:
let response = flow.handle(request).await;
```

- `spec/` describes the protocol.
- `crates/protocol` holds its types.
- `AGENTS.md` has the commands and conventions.

go-workflow is the reference implementation the core is checked against.

## License

MIT
