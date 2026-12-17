# Data model

The World data a run is recorded in. Types are in `crates/protocol`
(`ids`, `time`, `payload`, `status`, `event`, `entities`, `queue`, `world`).
The shapes follow the Workflow SDK's World spec, version 9
(`SPEC_VERSION`), so SDK tooling reads runs of every language.

## Runs are event logs

A run is an append-only log of events. Runs, steps, hooks and waits are views
a World derives from it, and the log is the only copy of their payloads:
views record which event holds a payload and read it from there.

Every event has a `runId`, an `eventId`, an `eventType` with its `data`, a
`correlationId` (the step, hook or wait it belongs to; empty for run events),
a `createdAt` and the writer's `specVersion`. `occurredAt` and `resumeId` are
set when the writer gave them.

| Event | Correlation | Data | Payload field |
| --- | --- | --- | --- |
| `run_created` | — | `workflowName`, `input`, `attributes`, `deploymentId`, `encryptionPublicKey`, `executionContext`, `startHook`, `allowReservedAttributes` | `input` |
| `run_started` | — | none, or the run's creation when it creates the run | `input` |
| `run_completed` | — | `output` | `output` |
| `run_failed` | — | `error`, `errorCode` | `error` |
| `run_cancelled` | — | none, or `cancelReason` | — |
| `attr_set` | — | `changes`, `writer`, `allowReservedAttributes` | — |
| `step_created` | step | `stepName`, `workflowName`, `input`, `inline`, `creatorMessageId` | `input` |
| `step_started` | step | `stepName`, `attempt`; on an inline step's first start also `workflowName`, `input`, `inline` | `input` |
| `step_completed` | step | `stepName`, `attempt`, `result`, telemetry | `result` |
| `step_retrying` | step | `stepName`, `attempt`, `error`, `retryAfter` | `error` |
| `step_failed` | step | `stepName`, `attempt`, `error`, telemetry | `error` |
| `hook_created` | hook | `token`, `metadata`, `isWebhook`, `isSystem`, `tokenRetentionUntil`, `force`, `forceClaimedFrom` | `metadata` |
| `hook_received` | hook | `payload`, `workflowName`, `token` | `payload` |
| `hook_disposed` | hook | none, or `token`, `forceClaimedBy` | — |
| `hook_conflict` | hook | `token`, `conflictingRunId` | — |
| `wait_created` | wait | `resumeAt`, `creatorMessageId` | — |
| `wait_completed` | wait | none, or `resumeAt` | — |
| `noop` | — | none | — |

Deleting a run's data removes each event's payload field and keeps the rest.
A `hook_created` without `isWebhook` reads as a webhook's.

Only a World writes `hook_conflict` and `noop`, and `run_created` is written
by creating a run, never appended.

## Identifiers

| ID | Form |
| --- | --- |
| Run | `wrun_` and a ULID. The ULID's time is the run's creation time; a World with regional run IDs sets its top bit as a region tag, which readers clear. |
| Step, hook, wait | `step_`, `hook_`, `wait_` and a correlation ULID drawn from the run's seed. |
| Event | `evnt_` and the event's slot as 26 decimal digits, from 1, so IDs sort in log order. |
| Wait view | The run ID and the wait's correlation ID joined by `-`. |

## The run's seed

Every ID, hook token and random value a run's workflow code uses comes from
one generator, so every replay draws the same values in the same order:

- The generator is seedrandom's ARC4, seeded with
  `<run ID>:<workflow name>:<deployment ID>`.
- Correlation IDs are monotonic ULIDs at the run's creation time. The first
  draws 16 values, one per character, each the floor of the value times 32,
  prepended so the first draw ends last. Each later ID is the previous one
  plus one and draws nothing.
- A hook token is 21 characters of Nano ID's URL alphabet, read from the end
  of 34 drawn bytes, each byte the floor of a value times 256, masked to 6
  bits.
- Random bytes for workflow code are drawn the same way, interleaved with the
  above in the order the code asks.
- A run with a start hook reserves the start hook's ID, `hook_` and the run
  ID's ULID. A hook that draws that ID draws again.
- Every value comes from the JavaScript libraries the Workflow SDK uses:
  seedrandom, ulid's `monotonicFactory` and Nano ID. The seed vectors in
  `vectors/seed/` hold their output.

The reference implementation is go-workflow's `worlds/core/seed.go`.

## Payloads

A value is stored as a payload. Payloads are made in two layers:

1. **Devalue text**: the Workflow SDK's value format, a JSON superset that
   keeps JavaScript types (dates, maps, sets, typed arrays, errors, and so on).
   Each SDK maps its language's values onto it. On the worker protocol this is
   an `EncodedValue`.
2. **The envelope**: a format prefix, optional compression (zstd by default,
   or gzip, for payloads of at least 1 KiB that save at least 5%), and
   optional encryption with the run's key (`encr`) or sealing to the run's
   public key (`encp`). This is a `Payload`, and only the core makes and opens
   it.

A run's argument list is stored as `[input]`, and a step's the same way.
Errors are stored in the SDK's error format.

The reference implementation is go-workflow's `internal/devalue`,
`internal/envelope` and `internal/sdkerror`.

## Wire encoding

Across the C ABI and WebAssembly, every message is CBOR. JSON is supported for
debugging and test vectors. In both, field names are camelCase and enum values
are snake_case. Bytes are CBOR byte strings, or standard base64 strings in
JSON. Timestamps are Unix milliseconds as integers, and durations are
milliseconds.

A host that talks to a World over go-workflow's World RPC, or stores events
itself, converts timestamps to that World's representation.

## Open questions

- **Timestamps.** The World RPC and the SDK's stores use their own time
  representations. The adapter rules need writing down once the Go and JS
  bindings exist.
- **Event data in the World.** go-workflow stores event data as JSON with
  base64 bytes, and the SDK stores `Uint8Array`s. The core only sees decoded
  events, but World adapters must agree.
