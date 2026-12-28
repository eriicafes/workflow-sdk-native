# Workflow SDK native

One World interface and one execution core for the
[Workflow SDK](https://workflow-sdk.dev) in every language. A run started
from Go can be stored by a JavaScript World, executed by a Rust worker and
read in the SDK's web UI, because every language records it the same way.

> Status: pre-1.0. The protocol may still change between releases.

| Language | SDK |
| --- | --- |
| JavaScript | The Workflow SDK, with the core as `@eriicafes/workflow-native` ([`js/native`](js/native/)) |
| Go | [go-workflow](https://github.com/eriicafes/go-workflow) |
| Rust | [`workflow-sdk-rs`](crates/sdk/) |

## Three roles

A workflow app has three parts:

- **Client**: starts runs and reads their results.
- **World**: stores runs and queues their work.
- **Executor**: runs the workflow and step code of each queued delivery.

```text
client ── starts a run ──▶ World ── queues a delivery ──▶ executor
                             ▲                               │
                             └──── records what happened ────┘
```

Usually all three run in one process. They can also be split: World Remote
serves a World over HTTP, so a client or executor in another process, or in
another language, uses it as its own. The SDK's web UI and CLI read any
World this way, through `@eriicafes/workflow-world-remote`. See
[`spec/world-remote.md`](spec/world-remote.md).

## The World interface

Every language's World has the shape of the JavaScript SDK's `World`:

- the same namespaces and methods (`runs.get`, `events.create`,
  `queue.queue`, `locks.tick`, `streams.write`, ...), with the same optional
  groups;
- one input per method, named after it (`EventsCreateInput`);
- the same type names (`QueuePayload`, `QueueMeta`, `QueueHandlerResult`,
  `Capabilities`, `Spec`, ...);
- the same `Capabilities`, under the SDK's names and meanings.

An executor takes a delivered `QueuePayload` and its `QueueMeta`, and
answers a `QueueHandlerResult`: acknowledge, or deliver again after a
timeout. See [`spec/data-model.md`](spec/data-model.md).

## Shared behavior

The core is written in Rust and runs without I/O: the host makes the World
calls it asks for. It ships as a Rust crate, a C library (`crates/ffi`) and
a WebAssembly module (`crates/wasm`), so every language executes runs with
the same:

- event log and replay rules, and divergence detection;
- step retries, timers, hooks and child runs;
- rate limits and locks;
- IDs, payload encoding and encryption.

Worlds decide their writes with the core too: its World rules decide what
`events.create` and `events.createBatch` may write and what they change
(the in-band fence, step, hook, wait and attribute checks, hook tokens,
rate limits, locks and run retention), what a lock tick (`locks.tick`)
does, and the release of an ended run, from the records the World reads
for them. The Rust SDK's Local World stores what they decide.

[`spec/worker-protocol.md`](spec/worker-protocol.md) describes how a
delivery runs between the core, its host and the SDK, and
[`spec/world-rules.md`](spec/world-rules.md) how a World decides its
writes.

## Conformance

The test vectors in [`spec/vectors/`](spec/vectors/) pin the core's
decisions and the Worlds' answers, generated from the Workflow SDK's own
Worlds and runtime. Every core build, binding and World runs them. See
[`spec/conformance.md`](spec/conformance.md).

## Contributing

[`AGENTS.md`](AGENTS.md) has the layout, commands and conventions.

## License

MIT
