# Conformance

Every core build and every binding runs the same test vectors, so languages
cannot drift apart. The vectors live in `spec/vectors/`. go-workflow's
`workflowtest` cases and its `sdk_*` ports of the Workflow SDK's tests are
their first source.

## Kinds of vectors

- **Wire vectors** (`vectors/wire/`): messages of each type the host and
  the core exchange, in JSON and in the CBOR the core writes, in hex, one
  file per type. `crates/core/tests/wire_vectors.rs` draws them from the
  delivery and World vectors and from the call sessions deciding the World
  vectors' writes, keeping a message of each shape, and checks they are
  current. A binding decodes the CBOR and re-encodes it byte for byte, so
  they pin the encoding of each type in `crates/protocol`.
- **Wire read vectors** (`vectors/wire-read/`): messages in the shapes a
  Workflow SDK World answers with, as cbor-x writes them (`Date`s as tag 1
  times, an event's data as `eventData`, tag 0 times, capabilities the core
  doesn't know), each with the CBOR and the JSON the core reads it as.
  `crates/core/tests/wire_vectors.rs` writes them and checks the core reads
  each as its JSON, so a host passes the SDK's values through.
- **Seed vectors** (`vectors/seed/`): a run ID, workflow name and deployment
  ID, followed by a sequence of draws (correlation IDs, hook tokens, random
  bytes) and what each returns. They pin the run's seed.
- **Payload vectors** (`vectors/payload/`): payloads the Workflow SDK wrote,
  what they open to, and the envelope options to wrap text with; keys are
  test keys. They pin the envelope.
- **Error vectors** (`vectors/errors/`): an error the core writes and its
  devalue text, as the Workflow SDK writes it. They pin the error format.
- **Delivery vectors** (`vectors/delivery/`): a scripted delivery. The
  vector lists:
  - the starting log and delivery;
  - the exact `Turn` sequence the core must produce;
  - the `Feed`s and `Command`s to answer it with, interleaved.

  They pin execution, and run against the core alone, with no World, SDK or
  language code.
- **State vectors** (`vectors/state/`): scenarios run against the Workflow
  SDK's `StateContext`s through its own serialization functions: the
  payloads a host hands the core, what the SDK writes or reads for each,
  and the reads it refuses. `crates/core/src/state/tests.rs` replays them
  against the core's contexts. They pin state references.
- **Pure vectors** (`vectors/pure/`): a call of one of the core's pure
  functions (`PureCall`) and its reply: a queue's routing, stream names and
  frames, run keys, the envelope's compression choice and health checks
  (the flow route's answer, the probe and the reading of its answer). Rust
  (`crates/core/tests/pure_vectors.rs`), Go (`go/core`) and JavaScript
  (`js/native/tests`) call them through the core each host links, so the three
  give the same answers.
- **World vectors** (`vectors/world/`): World calls, each with the time it
  is made at and the answer of the Workflow SDK's reference World. They pin
  what a World answers, for Worlds written for the core.
- **World Local vectors** (`vectors/world-local/`): World vectors of rate
  limits and locks, answered by the Workflow SDK's Local World, which keeps
  both. They pin what a World that declares rate limits and locks answers.
- **World client vectors** (`vectors/world-client/`): the same, with the
  client calls (`ClientCall`s) that read runs, steps, events, hooks and
  streams. They pin what a World answers tools and clients.
- **Transaction vectors** (`vectors/transactions/`): World calls a World with
  transactions decides through call sessions, each with its time and answer, and
  optional `limits` for the World. They pin what a session adds around the World
  rules (`world-rules.md`, "Transactions and sessions"): the lock tick a waiting
  lock call is answered with, a client's `run_started` of a started run, and an
  ended run's release over several `runs.reclaim`s.
- **World Remote vectors** (`vectors/world-remote/`): the World Remote
  protocol's encodings, errors, stream reads and deliveries, and scripts of
  RPC calls a server answers (`world-remote.md`).
- **Engine vectors** (`vectors/engine/`): the engine the SDK's
  `useQuickJSVm` chooses for a run from its `executionContext` and the
  host's `WORKFLOW_VM`, or the error it throws (see "QuickJS runs" in
  `worker-protocol.md`).
- **QuickJS vectors** (`vectors/quickjs/`): runs of a corpus of
  workflows on the Workflow SDK's node:vm and QuickJS engines, on its Local
  World, and the log each wrote. They pin what the core writes for a run on
  QuickJS, and where it differs from a run on node:vm.
- **Benchmark deliveries** (`vectors/bench/`): delivery vectors too large
  to read, written compactly, replayed to measure the core
  (`cargo bench -p workflow-sdk-rs-ffi --features json`). They play as delivery vectors do.

## Format

Each vector is one JSON file:

```json
{
  "name": "step completes on its first attempt",
  "source": "go-workflow worlds/core/durable_step_test.go > TestDurableStepRecordsRetryAndCompletionEvents",
  "kind": "delivery",
  "host": { "...": "Host" },
  "start": { "...": "DeliveryStart" },
  "script": [
    { "turn": { "actions": [{ "type": "worldCall", "id": 1, "call": { "...": "..." } }] } },
    { "feed": { "now": 0, "answers": [{ "type": "worldResult", "id": 1, "result": { "ok": "..." } }] },
      "turn": { "actions": [{ "type": "replay", "jobs": ["..."] }] } },
    { "command": { "type": "step", "...": "..." }, "reply": { "type": "stepScheduled", "...": "..." } },
    { "feed": { "now": 0, "answers": [{ "type": "replayed", "result": { "type": "suspended" } }] },
      "turn": { "actions": [{ "type": "done", "outcome": { "type": "ack" } }] } }
  ]
}
```

`source` names the upstream test the vector came from, as go-workflow's
`// SDK:` comments do, so every upstream test is accounted for.

### Delivery vectors

A delivery vector's `host` is a `Host`, its `start` a `DeliveryStart`, and its `script` plays the
delivery in order:

- The first entry's `turn` holds the `Turn` the machine starts with.
- `feed` holds a `Feed` to feed it, and `turn` the `Turn` the machine must
  return, compared as decoded values. World calls and timers are numbered
  from 1 in the order the machine asks for them, across the delivery.
- `command` and `reply` hold a `Command` the SDK sends while the workflow
  runs and the `CommandReply` the machine must answer with. After a replay
  that does not start with `StartWorkflow`, they are only the commands the
  workflow sends from where it suspended.
- `stepCommand` and `reply` hold a `StepCommand` step code sends while its
  step runs and the `CommandReply` the machine must answer with.

A script ends with the `done` the delivery ends with. Its runs are not
encrypted, so every payload the core writes is the same bytes in every
core, except that compressed bytes differ between encoders: a compressed
payload (`zstd` or `gzip`) is compared by its codec and the text it opens
to. The payload vectors cover encryption. The `step-*` vectors come from
the SDK's step handler (`runtime/spec9/step-handler.js` and
`step-executor.js` in `@workflow/core` 5.13.2), with the error payloads the
core writes made by the SDK's own serializer.

The `orchestrator-*` vectors come from the SDK's orchestrator delivery
(`runtime/spec9/delivery.js`). Their step IDs and random values are drawn
with the SDK's own generators, seeded as the SDK seeds a run, and the
errors the core writes are built with the SDK's error classes and
serializer.

### Seed vectors

A seed vector names a run and lists the draws its seed makes, in order. Each
draw is an object with one key, the kind of draw, whose value is what the
draw returns:

```json
{
  "name": "all draw kinds, with a Workflow SDK workflow name",
  "source": "go-workflow worlds/core/testdata/seed.json, generated with seedrandom, ulid's monotonicFactory and Nano ID",
  "kind": "seed",
  "runId": "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX",
  "workflowName": "workflow//./src/workflows/order//processOrder",
  "deploymentId": "dpl_abc123",
  "createdAt": 1742984105076,
  "draws": [
    {"float": 0.8226783384368473},
    {"ulid": "01JQ8Z5K3MFYCPCM3H3DPQJ2AE"},
    {"hookToken": "NRn7NjuHE-11NYsT2ijIG"},
    {"bytes": "5ec7a3f8a7"}
  ]
}
```

- `createdAt` is the time read from the run ID, in Unix milliseconds, with
  the regional tag bit cleared.
- `float` is a value in [0, 1).
- `ulid` is a correlation ULID, without its `step_`, `hook_` or `wait_`
  prefix.
- `hookToken` is a hook token.
- `bytes` is random bytes in hex; its length says how many to draw.

### State vectors

A state vector is a scenario's `ops`, in order, on named contexts. Ids are
allocated `v1`, `v2`, ... across the scenario, as the SDK allocated them. A
run of 64 or more of one character in a vector's strings is written
`\u0000`, the character, the run's length and `\u0000`; devalue text never
holds a NUL. An op is one of:

- `context`: a new context, rebuilt by recovery when `writesSourceRefs` is
  false.
- `source`: registers a payload's strings under `id`.
- `ingest`: reads a payload of the log into a context, under `source` when
  it has one, as recovery does.
- `write`: writes `text`, a step input (`input`) or a step output, with its
  plain objects and arrays as state when `tracked`, in the layer the last
  `readInput` opened when `step`; `expect` is the text written, or null
  when it is unchanged.
- `readInput`, `read`: reads a step input or a step output; `expect` is the
  value read, or null when it is the text's own. Values are compared, not
  text: the core writes a rebuilt value without the object identity the
  SDK's has.
- `readFails`: a read refused with `error`, a missing version, base or
  source when `missing`.
- `needsRecovery`: whether reading `text` needs versions the context lacks.

### Payload vectors

Payload vectors are made with the Workflow SDK's own functions. All hex is
lowercase, and `runKey` is a 32-byte run key. A vector is one of:

- `runKeys`: `runKey` and the `publicKey` derived from it.
- `open`: a `payload`, an optional `runKey`, and either the `text` it opens
  to or `error: "invalid"` when it must be refused.
- `wrap`: a `text` (or `textHex` for bytes that are not text), a
  `compression` (`none`, `zstd`, `gzip`), an `encryption` (`none`, `run`, or
  `sealed` to the run key's public key), an optional `runKey`, and the
  `outer` prefix the wrapped payload starts with. Encryption is random and
  compressed bytes may differ between encoders, so a test checks the outer
  prefix and that the payload opens back to the text.

```json
{
  "name": "text under 1 KiB is not compressed",
  "kind": "wrap",
  "text": "[\"small\"]",
  "compression": "zstd",
  "encryption": "none",
  "outer": "devl",
  "source": "@workflow/core 5.13.2 and devalue 6.0.4"
}
```

### Error vectors

An error vector holds an `error` and its devalue `text`. The error has a
`type` (`Error` for a plain error), an optional `name` for a plain error, a
`message`, optional `fields` of a typed error as `[key, value]` pairs in the
order they are written, an optional `stack` (the header `<name>: <message>`
when absent), and an optional `cause`, itself an error.

```json
{
  "name": "an Error with a class name",
  "kind": "error",
  "error": {
    "type": "Error",
    "name": "CorruptedEventLogError",
    "message": "replay diverged three times"
  },
  "text": "[[\"Error\",1],{\"name\":2,\"message\":3,\"stack\":4},\"CorruptedEventLogError\",\"replay diverged three times\",\"CorruptedEventLogError: replay diverged three times\"]",
  "source": "@workflow/core 5.13.2 and devalue 6.0.4"
}
```

### World vectors

A World vector's `script` plays World calls in order against a new, empty
World. Each entry holds `now`, the World's clock for the call, the `call`
(a `WorldCall`) and its `result`, `{"ok": WorldResult}` or
`{"err": WorldError}`. A World passes when it answers every call with the
`result`, messages included. Fields left out and fields at their default
(`false`, `null`, empty) are the same.

```json
{
  "name": "a second run_created of a run is refused",
  "source": "@workflow/world-sim src/store.ts (vercel/workflow ae9b029) > create: per-event-type validation, run_created",
  "kind": "world",
  "script": [
    {
      "now": 1742984105076,
      "call": { "method": "events.create", "input": { "runId": "wrun_...", "event": { "eventType": "run_created", "...": "..." }, "options": {} } },
      "result": { "ok": { "event": { "event": { "...": "..." }, "allocated": 1, "...": "..." } } }
    },
    {
      "now": 1742984105076,
      "call": { "method": "events.create", "input": { "...": "..." } },
      "result": { "err": { "code": "conflict", "sentinel": "entity_conflict", "name": "EntityConflictError", "message": "Workflow run \"wrun_...\" already exists" } }
    }
  ]
}
```

The reference World is `@workflow/world-sim`'s store, the SDK's in-memory
implementation of the World contract. It keeps the World's refusals (the
in-band fence, terminal-run guards, step ordering, hook tokens, waits) and
leaves out what only concurrency needs: locks, rate limits, batches, queues,
streams and encryption keys, which answer `unimplemented`.

### World Local vectors

A World Local vector plays as a World vector does, with `kind` `world`, in
its own directory because its reference World is another:
`@workflow/world-local`'s storage, the SDK's Local World, which decides rate
limits and locks in each write. Its runs are of spec version 11
(`SPEC_VERSION_LOCKS`) for locks and 10 (`SPEC_VERSION_RATE_LIMITS`) for rate
limits. They cover `rate_created` answered as `rate_acquired`, `rate_created`
or `rate_failed`, a `rate_acquired` refused as `too_early` before its slot,
bursts and late wakes; `lock_created` answered as `lock_acquired` or
`lock_created` with its `retryAt`, the `lockHandoffs` of a release or of a
run's end, fencing tokens, leases running out, a waiting claim refused as
`too_early` with its `retryAt`, and the lock refusals (`lock-not-held`,
`lock-call-unknown`, `lock-acquired-without-lock-created`,
`lock-request-mismatch`). world-local runs no lock ticks: it names no
`lockTick` and answers `locks.tick` `unimplemented`, so no vector pins a tick.

### QuickJS vectors

A QuickJS vector is one workflow of the corpus `generate/quickjs.mjs`
declares (steps in sequence and in parallel, sleeps, a failing step, random
values, hooks, a disposed hook, a hook raced with a sleep, an abort
controller, attributes, a lock, a rate limit, a child run, a failing
workflow), run on the SDK's Local World once with `WORKFLOW_VM=node` and
once with `WORKFLOW_VM=quickjs`, under the same run ID. It holds each run's
outcome and log, each event as its type, correlation ID and data, and their
`differences`, event by event. A run on QuickJS goes through the SDK's
QuickJS orchestrator, so its log is the one the core writes for the run when
a host runs QuickJS (see "QuickJS runs" in `worker-protocol.md`). IDs, UUIDs
and random values, which the run's seed draws, are renamed in order of
appearance, and the World's times, the host's details, measured latencies
and stacks are left out. The logs differ in the run's `executionContext`,
which records the engine, and in the step latency telemetry of inline steps: a QuickJS run's first
inline step records `retained`; where node:vm records an optimistic or
preclaimed start, for a step after a hook, lock or rate limit call or for a
step that fails, QuickJS records none; and the step after a hook's
disposal or an abort controller's first step records no telemetry. No core
test plays them: the JavaScript port's tests check its QuickJS runs against
the SDK's.

### World client vectors

A World client vector plays as a World vector does, with `kind`
`world-client`. An entry holds either a `call` or a `client`, a
`ClientCall`, whose `result` is `{"ok": ClientResult}` or
`{"err": WorldError}`. World calls set the World up; `streams.writeMulti`
entries write the streams the client calls read.

The reference World is world-sim's store with its in-memory streamer. It
has no methods for `runs.setAttributes`, `runs.deleteDataMany` and the
`analytics.*` calls, which answer `unimplemented`. Its `streams.getChunks`
takes a cursor and no `startIndex`; the generator reads from a `startIndex`
by passing the chunk's position as the cursor, which the streamer's cursors
are.

### World Remote vectors

Values are JSON with markers for what JSON has no form of: `{"$bytes":
base64}`, `{"$data": value}` for bytes holding an event's data in CBOR and `{"$time":
RFC 3339}` for a time, CBOR tag 0 or, in event data, tag 1. A vector is one of:

- `remoteWire`: a `value` and its `cbor` in hex. A reader decodes the CBOR to
  the value. A writer's encoding of the value decodes to it too, though its
  bytes may differ.
- `remoteError`: an RPC `error` and its envelope's `cbor`, and what a client
  reports for it in `expect`: the Workflow SDK error's `name`, its `code`,
  `status` and `fields`.
- `remoteStreamRead`: a stream read's body as the network `reads` that
  carried it, in hex, with the `startIndex` read from, and the `chunks` a
  reader returns and how the read `end`s. A `reconnect` is the read made
  after a body that was cut off: the `startIndex` it asks for and its body.
- `remoteDelivery`: a delivery `request` to an app's flow route with the
  route's `token` and queue `prefix`, the `message` and metadata the
  handler receives, and, for each handler `outcome`, the response's
  `status` and `body`.
- `remoteDeliveryRefused`: deliveries the route refuses, with their status.
- `remoteScript`: RPC calls, each a `method`, its `input` and the
  `rpcVersion` to send when it is not 1, with the `output` or `error` a
  server answers, against a new, empty World. An expected value matches when
  every key it names matches: `{"$any": true}` matches any value,
  `{"$capture": name}` any value, which it names, and `{"$var": name}`
  stands for the captured value, in later calls too.

## Running them

- **The Rust core**: a test in `crates/core` runs every vector.
- **The World rules**: `crates/core/tests/world_rules_vectors.rs` plays every
  World and World Local vector through the core's call sessions
  (`world-rules.md`) on an in-memory World, which answers `runs.get`,
  `events.list` and `events.get` itself, and every transaction vector
  (`vectors/transactions/`), which pins what a session adds around the rules:
  lock tick IDs, a client's `run_already_started` and an ended run's release. It
  plays the World vectors up to the same calls the Rust SDK's Local World does,
  since the rules are world-local's. `crates/core/tests/world_rules_locks.rs`
  plays what the vectors don't hold, with the same store: `locks.tick`, the
  per-World limits and `runs.reclaim`, and
  `crates/core/tests/world_rules_retention.rs` plays `runs.deleteData` and
  `runs.expire`.
- **The protocol**: a test in `crates/protocol` decodes every World, World
  Local and World client vector and encodes it back.
- **World implementations**: each SDK's Worlds run the vectors against
  their own code. A World answers each World vector up to the first call
  where it answers otherwise than world-sim, its test naming each with its
  reason. The Rust SDK's Local World does, deciding its writes with the
  core's World rules, and answers every World Local vector exactly.
- **Bindings**: each runs the wire, seed, payload and error vectors against
  its own code, and the delivery vectors through its C ABI or wasm build.
- **World Remote**: `@eriicafes/workflow-world-remote` runs the wire, error, stream
  read and delivery vectors. A server runs the scripts and the wire vectors:
  go-workflow's `worlds` package does, reading them from the checkout of
  this repository beside it or from `WORLD_REMOTE_VECTORS`. The Rust SDK's
  `remote` feature runs both sides: `crates/sdk/tests/remote.rs` runs the
  scripts against its server over the testing World, and its unit tests run
  the wire, error, stream read and delivery vectors against `RemoteWorld`.

## Generating them

`spec/vectors/generate/` holds the scripts that write the payload, error and
delivery vectors from the Workflow SDK's own code, with the SDK packages
pinned in its `package.json`. `pnpm generate` writes them again:

- `payload.mjs`: the payload and error vectors, with the SDK's serializer,
  compression and encryption. Its randomness, including the sealed boxes'
  X25519 keys, comes from a fixed stream (`seeded.mjs`), so encrypted
  payloads are the same bytes on every run.
- `step.mjs`: the `step-*` delivery vectors.
- `orchestrator.mjs`: the `orchestrator-*` and `lock-tick*` delivery
  vectors, and `bench/orchestrator-replay.json`.
- `world.mjs`: the World vectors, by playing World calls through
  `@eriicafes/workflow-native`'s World adapter against world-sim's store with a
  fixed clock. Each call reaches the World as the CBOR the core sends it
  in, and each answer is written in the protocol's form as the core reads
  it, both through the protocol crate's types
  (`protocol-form.mjs`, which runs
  `crates/protocol/examples/protocol_form.rs`), as do `world-local.mjs`'s
  and `world-client.mjs`'s. world-sim is private to vercel/workflow, so its
  `src/store.ts` is copied to `world-sim/store.ts` unchanged, from the
  commit `world-sim/source.json` names, and Node runs it by stripping its
  types.
- `world-local.mjs`: the World Local vectors, the same way, against
  `@workflow/world-local`'s storage (`createStorage`) in a new data
  directory per vector. world-local reads its clock from `Date`, so the
  generator replaces `Date` with one whose `now` is the call's, as the SDK's
  own tests fake `Date`; runs are named and events are numbered by their log
  slot, so nothing else varies. It pins world-local 5.7.2, the release whose
  storage is that of the commit world-sim's copy names.
- `world-client.mjs`: the World client vectors, the same way, with
  world-sim's `src/streams.ts` copied to `world-sim/streams.ts` from the
  same commit.
- `world-remote.mjs`: the World Remote vectors, from the cases it declares,
  encoded with cbor-x.
- `engine.mjs`: the engine vectors, from the SDK's `useQuickJSVm` on the
  inputs of its vm-mode tests and a few more.
- `quickjs.mjs`: the QuickJS vectors, by running the corpus with the SDK's
  runtime on `@workflow/world-local`, each run in a new data directory with
  its messages handled in process. Runs are named with ULIDs of the time it
  runs, which the Local World requires, so its IDs are renamed.

CI generates them and fails when the output differs from what is committed.
The seed vectors were copied from go-workflow's `worlds/core/testdata`,
before go-workflow ran on this core, and have no generator.

## Upstream tests not converted

Upstream tests that have no vector, by topic, and why. A topic is listed
once its vectors are converted.

### Orchestrators, divergence and fencing

| Test | Why |
|---|---|
| go-workflow `runtime_test.go` `TestReplayDivergenceRequeuesTheDivergedStepDelivery` | go-workflow queues a recovery delivery after a divergence; the core replays again in place from a fresh read, as the SDK does (`orchestrator-divergence-recovers`). |
| go-workflow `runtime_test.go` `TestCompensationDeliveryErrors` | Rollbacks are go-workflow's own; the SDK has none. |
| go-workflow `runtime_test.go` `TestSelectKeepsTheFirstPromiseToSettleAcrossReplays`, `TestDoneGivesTheSameAnswerOnEveryReplay`, `TestThenSettlesANilCallbackResultWithAnError` | Promise combinators are the language SDK's; the core sees only the commands they send. |
| go-workflow `runtime_test.go` `TestFirstDeliveryOfARunReplaysWithoutReadingTheLog`, `TestFirstDeliveryOfAnOldMessageReadsTheLog` | A first delivery that skips reading the log is an optimization the core doesn't make yet; every orchestrator reads the run and its log. |

### Waits

| Test | Why |
|---|---|
| go-workflow `durable_wait_test.go` `TestCancelledDeadlinesDoNotFireOnReplayAfterExpiry` | Cancellation contexts are go-workflow's own; cancellation in the core is a later topic. |
| go-workflow `timers_test.go` `TestHandoffArmsTheEarliestOpenWaitOfItsOwnChainWhenItCreatedIt` | A handoff to a new message is part of lingering, which the core doesn't do. |
| go-workflow `timers_test.go` `TestDeliveryThatMayHoldACoalescedTimerArmsNearDueWaitsByTheSecond`, its last check | A process remembering the near-due timers it sent needs state across deliveries: the core names the key as the call's `once` (`orchestrator-wait-near-due`), and the host keeps the keys. |

### Hooks

| Test | Why |
|---|---|
| go-workflow `durable_hook_test.go` `TestDeferredDisposalSurvivesSuspensionAndRunsOnApplicationPanic` | Deferred disposal is the language SDK's; the core sees only the `DisposeHook` it sends. |
| go-workflow `durable_hook_test.go` `TestDurableHookCancellationIsReturnedToTheWorkflow` | Cancellation contexts are go-workflow's own. |
| go-workflow `runtime_test.go` `TestHookNextSkipsAPayloadThatFailsToDecode` | Decoding a payload is the language SDK's. |
| go-workflow `runtime_test.go` `TestResumeHookReportsARecordedPayloadItCouldNotQueue` | Resuming a hook is a client call, not a delivery. |
| go-workflow `runtime_test.go` `TestDeploymentAffinityAddressesHookResumesToTheRunsDeployment` | The same, addressed to the run's deployment. |
| go-workflow `runtime_test.go` `TestFirstDeliveryOfAStartHookCandidateTheWorldDidNotAdmit` | A first delivery that creates its run from the message is not in the core. |

### Inline steps

| Test | Why |
|---|---|
| go-workflow `durable_inline_step_test.go` `TestFlowWaitingOnAnInlineStepTakesAPushedPayloadBeforeItReadsTheLog`, `TestFlowWaitingOnAnInlineStepPollsTheLogWithoutAPush` | Waiting on another delivery's inline step is go-workflow's own; the core runs an open inline step again. |
| go-workflow `runtime_test.go` `TestFlowStopsRunningStepsInlineHalfwayToItsDeadline` | Not in the Workflow SDK, which stops `inlineStepDeadlineMargin` before the end of its `maxInlineStepsDuration` window (`orchestrator-inline-margin`). |
| go-workflow `runtime_test.go` `TestRunCanCancelItselfThroughAnInlineStep` | Cancellation in the core is a later topic. |
| go-workflow `worlds/local` `recovery_test.go` `TestRecoveryReleasesOrphanedInlineSteps`, `sdk_recovery_test.go` `TestSDKRecoveryReleasesAnInlineStepBeforeQueueingItsRun` | Recovery deliveries are part of the run-level rules. |

### Run-level rules

| Test | Why |
|---|---|
| go-workflow `budget_test.go` `TestReplayTimeoutReadsItsEnvironmentVariable`, `TestReplayTimeoutRetriesReadsItsEnvironmentVariable` | Environment variables are the host's; it passes the budget in `Limits.replayTimeout`. |
| go-workflow `worlds/vercel` `world_storage_events_test.go` `TestEventsListReportsTheRunsEventLimit` | A World's own test; the core reads `maxEvents` from the page. |
