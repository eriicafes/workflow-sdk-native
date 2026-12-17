# Workflow SDK native

A shared runtime for the [Workflow SDK](https://workflow-sdk.dev): one Rust
core that executes durable workflow runs, used by the Workflow SDK's
JavaScript runtime and by native SDKs in Go, Rust, Swift and more.

Each language keeps its own way of writing workflows and steps. The core gives
every language the same execution: the same event log, the same replay rules,
retries, timers and hooks, and the same stored data, so runs of every language
show up in the Workflow SDK's tooling.

> Status: early design. The wire types and the protocol draft are in place;
> the core is not written yet.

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

- `spec/` describes the protocol.
- `crates/protocol` holds its types.
- `AGENTS.md` has the commands and conventions.

go-workflow is the reference implementation the core is checked against.

## License

MIT
