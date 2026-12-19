# Conformance

Every core build and every binding runs the same test vectors, so languages
cannot drift apart. The vectors live in `spec/vectors/`. go-workflow's
`workflowtest` cases and its `sdk_*` ports of the Workflow SDK's tests are
their first source.

## Kinds of vectors

- **Wire vectors** (`vectors/wire/`): a message in JSON and its CBOR bytes in
  hex. Every binding decodes both and re-encodes them byte for byte. They pin
  the encoding of each type in `crates/protocol`.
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
  - the exact `Next` sequence the core must produce;
  - the `HostInput` and `Command` answers to feed it, interleaved.

  They pin execution, and run against the core alone, with no World, SDK or
  language code.
- **World vectors** (`vectors/world/`): World calls, each with the time it
  is made at and the answer of the Workflow SDK's reference World. They pin
  what a World answers, for Worlds written for the core.
- **Benchmark deliveries** (`vectors/bench/`): delivery vectors too large
  to read, written compactly, replayed to measure the core
  (`PERFORMANCE.md`). They play as delivery vectors do.

## Format

Each vector is one JSON file:

```json
{
  "name": "step completes on its first attempt",
  "source": "go-workflow worlds/core/durable_step_test.go > TestDurableStepRecordsRetryAndCompletionEvents",
  "kind": "delivery",
  "start": { "...": "DeliveryStart" },
  "script": [
    { "expect": { "type": "effects", "effects": ["..."] } },
    { "send": { "now": 0, "input": { "type": "effectCompleted", "...": "..." } } },
    { "expect": { "type": "activate", "...": "..." } },
    { "command": { "type": "scheduleStep", "...": "..." }, "reply": { "type": "stepScheduled", "...": "..." } },
    { "send": { "now": 0, "input": { "type": "yield", "result": { "type": "blocked" } } } },
    { "expect": { "type": "done", "outcome": { "type": "ack" } } }
  ]
}
```

`source` names the upstream test the vector came from, as go-workflow's
`// SDK:` comments do, so every upstream test is accounted for.

### Delivery vectors

A delivery vector's `start` is a `DeliveryStart`, and its `script` plays the
delivery in order:

- `expect` holds the `Next` the machine must return at that point, compared
  as decoded values. Effects are numbered from 1 in the order the machine
  asks for them, across the delivery.
- `send` holds a `HostMessage` to feed it.
- `command` and `reply` hold a `Command` the SDK sends while the workflow
  runs and the `CommandReply` the machine must answer with.
- `stepCommand` and `reply` hold a `StepCommand` step code sends while its
  step runs and the `CommandReply` the machine must answer with.

A script ends with the `done` the delivery ends with. Its runs are not
encrypted, so every payload the core writes is the same bytes in every
core, except that compressed bytes differ between encoders: a compressed
payload (`zstd` or `gzip`) is compared by its codec and the text it opens
to. The payload vectors cover encryption. The `step-*` vectors come from
the SDK's step handler (`runtime/spec9/step-handler.js` and
`step-executor.js` in `@workflow/core` 5.13.0), with the error payloads the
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
  "source": "@workflow/core 5.13.0 and devalue 6.0.4"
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
  "source": "@workflow/core 5.13.0 and devalue 6.0.4"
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
  "source": "@workflow/world-sim src/store.ts (vercel/workflow 5740909) > create: per-event-type validation, run_created",
  "kind": "world",
  "script": [
    {
      "now": 1742984105076,
      "call": { "method": "events.create", "input": { "runId": "wrun_...", "event": { "eventType": "run_created", "...": "..." }, "options": {} } },
      "result": { "ok": { "event": { "event": { "...": "..." }, "inBandCount": 1, "...": "..." } } }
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

## Running them

- **The Rust core**: a test in `crates/core` runs every vector.
- **The protocol**: a test in `crates/protocol` decodes every World vector
  and encodes it back.
- **World implementations**: `crates/world-sim` answers every World vector
  as world-sim does. Its `tests/core.rs` runs an orchestrator delivery of the
  core against it, with its capabilities, so the core writes one event at a
  time.
- **Bindings**: each runs the wire, seed, payload and error vectors against
  its own code, and the delivery vectors through its C ABI or wasm build.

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
  `@workflow/native`'s World adapter against world-sim's store with a
  fixed clock. world-sim is private to vercel/workflow, so its
  `src/store.ts` is copied to `world-sim/store.ts` unchanged, from the
  commit `world-sim/source.json` names, and Node runs it by stripping its
  types.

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
| go-workflow `timers_test.go` `TestDeliveryThatMayHoldACoalescedTimerArmsNearDueWaitsByTheSecond`, its last check | A process remembering the near-due timers it sent needs state across deliveries; the core sends them again and the queue drops them by key (`orchestrator-wait-near-due` covers the rest). |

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
| go-workflow `durable_inline_step_test.go` `TestInlineStepsRecordLatencyTelemetryOnTheirFinalEvent` | Step telemetry is not written yet. |
| go-workflow `durable_inline_step_test.go` `TestFlowWaitingOnAnInlineStepTakesAPushedPayloadBeforeItReadsTheLog`, `TestFlowWaitingOnAnInlineStepPollsTheLogWithoutAPush` | Waiting on another delivery's inline step is go-workflow's own; the core runs an open inline step again. |
| go-workflow `runtime_test.go` `TestFlowStopsRunningStepsInlineHalfwayToItsDeadline` | Delivery deadlines are go-workflow's own; the core uses `maxInlineStepsDuration`. |
| go-workflow `runtime_test.go` `TestRunCanCancelItselfThroughAnInlineStep` | Cancellation in the core is a later topic. |
| go-workflow `worlds/local` `recovery_test.go` `TestRecoveryReleasesOrphanedInlineSteps`, `sdk_recovery_test.go` `TestSDKRecoveryReleasesAnInlineStepBeforeQueueingItsRun` | Recovery deliveries are part of the run-level rules. |

### Run-level rules

| Test | Why |
|---|---|
| go-workflow `budget_test.go` `TestReplayTimeoutReadsItsEnvironmentVariable`, `TestReplayTimeoutRetriesReadsItsEnvironmentVariable` | Environment variables are the host's; it passes the budget in `Limits.replayTimeout`. |
| go-workflow `worlds/vercel` `world_storage_events_test.go` `TestEventsListReportsTheRunsEventLimit` | A World's own test; the core reads `maxEvents` from the page. |
