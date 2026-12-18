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

## The Rust SDK

`crates/sdk` is the Workflow SDK for Rust (`workflow-sdk-rs`, used as
`workflow`):

```sh
cargo add workflow-sdk-rs --features local
cargo add tokio --features macros,rt-multi-thread
```

```rust
use std::time::Duration;
use workflow::{step, workflow, Worker};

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
    let worker = Worker::new(workflow::local::LocalWorld::open_default()?);
    tokio::spawn({ let worker = worker.clone(); async move { worker.run().await } });
    let run = place_order.start("order_1".into(), 4200).await?;
    println!("{}", run.result().await?);
    Ok(())
}
```

Steps stay regular functions: called outside a workflow they run their
body. Workflows and steps are found at link time, and named
`workflow//<module>//<function>` and `step//<module>//<function>`. The
`local` feature is the Workflow SDK's Local World, which stores runs in
SQLite where the SDK's CLI and web UI read them, and `testing` has an in-memory World. See `crates/sdk/examples/`.

### On Vercel

The `vercel` feature runs workflows on Vercel as `@workflow/world-vercel`
does: runs are stored by Vercel's workflow API and their messages carried by
Vercel Queues, which pushes each one to the deployment's flow route,
`/.well-known/workflow/v1/flow`. `VercelWorld::from_env` reads the
deployment, project, region, OIDC token and deployment key from the
variables Vercel sets; serve the route with `VercelWorld::handle`, which
takes and returns `http` types, from any framework:

```rust
let world = workflow::vercel::VercelWorld::from_env();
let worker = workflow::Worker::new(world.clone());
// In the flow route, with the request as `http::Request<bytes::Bytes>`:
let response = world.handle(&worker, request).await;
```

- `spec/` describes the protocol.
- `crates/protocol` holds its types.
- `AGENTS.md` has the commands and conventions.

go-workflow is the reference implementation the core is checked against.

## License

MIT
