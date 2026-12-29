# World Remote

World Remote serves a World to another process over HTTP. A workflow app
has three parts:

- **Client**: starts runs and reads their results.
- **World**: stores runs and queues their work.
- **Executor**: runs the workflow and step code of each queued delivery.

Usually all three run in one process. World Remote splits them, and the app
keeps at least the client:

- **Client only**: the server holds the World and executes its deliveries.
  The Workflow SDK's web UI and CLI are such clients.
- **Client and executor**: the server holds only the World and pushes each
  delivery to the app's flow route (see Deliveries).

An app uses World Remote when it can't hold the World's credentials or
libraries, or shouldn't reach its storage. It reaches the World over HTTP
instead, with a token, other authentication, or a private network.

The process that holds the World is the server, and the app is its client.
Any implementation of this document can be either.

A Workflow SDK app selects its client with:

```
WORKFLOW_TARGET_WORLD=@eriicafes/workflow-world-remote
WORKFLOW_REMOTE_URL=https://app.example.com/v1/workflow
WORKFLOW_REMOTE_TOKEN=...
WORKFLOW_REMOTE_DEPLOYMENT_ID=...
```

`WORKFLOW_REMOTE_URL` is the server's base URL, which every route below is
under. The app that serves the World chooses its path; there is no default.
`WORKFLOW_REMOTE_TOKEN` is the token the server requires.
`WORKFLOW_REMOTE_DEPLOYMENT_ID` is optional and described under
[Deployments](#deployments).

The conformance vectors are in [`vectors/world-remote/`](vectors/world-remote/).

## Routes

| Route | Purpose |
| --- | --- |
| `POST {base}/rpc/{method}` | The RPC. |
| `GET {base}/rpc/streams.read?runId=&name=&startIndex=` | A stream read. |
| `GET {base}/rpc/streams.writeSession?runId=&name=&writerId=` | The stream socket for a writer, which a server may leave out. |
| `GET {base}/rpc/events.subscribe?runId=&afterSlot=` | A run's event feed, when the handshake's `features.eventsFeed` is set. |

A server reads the method from what follows the last `/rpc/` of the path, so
it can be mounted under any base path. The `GET` routes take their input as
query parameters and answer 400 without a `runId`. A stream's `name` may be
empty.

The server sends a run's deliveries to the client's app, which serves them at
its flow route (see Deliveries). Webhooks are the app's too (see Webhooks).

### Authentication

With a token, every route needs `Authorization: Bearer {token}` and answers
401 with `WWW-Authenticate: Bearer` otherwise. A server must not treat an
empty token as no token: one configured with an empty token refuses every
client request. Deliveries carry the same bearer token, and the client refuses one without
it with 401.

The token is the default, not the only check. A server can put its own
middleware around the client routes, such as a session or address check, in
place of the token or with it. A client sends its own headers and can use its
own HTTP client, such as one with a client certificate. The app's flow route
can decide which deliveries it serves in place of the token, such as by a
signature.

## The RPC

A call is a `POST {base}/rpc/{method}`, such as `POST {base}/rpc/runs.get`,
with `Content-Type: application/cbor` and a body of at most 8 MiB: the
method's input as CBOR. A method that takes no input accepts an empty body
or null.

A client sends the RPC version it speaks as `X-Workflow-RPC-Version: 1`. A
server answers a call whose version it does not speak with an
`invalid_argument` error, and serves a call without one.

The server answers every request it could read with status 200 and
`Content-Type: application/cbor`:

```
{ output: any }          a success; an empty output is an empty map
{ error: RPCError }      a failure
```

Any other status, or a body that does not decode, is a transport failure the
client reports as such. A request with another content type is refused with
415.

### Encoding

- **Names.** Maps that stand for records have lower camel case keys:
  `runId`, `createdAt`, `seqInBand`. An acronym is one word: `runId`,
  `deploymentId`, `baseUrl`. Maps that hold data keep their
  keys as they are: `attributes`, `executionContext`, `traceCarrier`, a
  webhook response's `header`.
- **Unknown keys** are ignored by both sides, and a missing key is its
  type's zero value: `""`, `0`, `false`, null.
- **Lists** may be null when empty. A reader treats null as `[]`, except in
  the `status` of `runs.list`, where null is every status and `[]` is none.
- **Times** are CBOR tag 0 RFC 3339 strings with up to nanosecond
  precision. A client may send untagged RFC 3339 strings.
- **Durations** are integers of nanoseconds.
- **Bytes** are CBOR byte strings. Payloads are bytes in the Workflow SDK's
  payload format (`data-model.md`).
- **Integers** of 2^32 or more are allowed wherever an integer is. A
  JavaScript client decodes them as `bigint` and reads a safe one as a
  `number`.
- **Event data** is a byte string holding the event's `eventData` in its own
  CBOR, as the core writes it (`data-model.md`): payloads are byte strings
  and times are tag 1 times. A server passes on the bytes its World holds. A
  `run_created` or `step_created` whose input was left out may hold it as an
  empty byte string, which a client reads as none.

### Errors

```
RPCError = {
  code: text,
  message: text,
  sentinel?: text,
  sdkCode?: text,
  status?: uint,
  details?: any,
  conflictingRunId?: text,
  retryAfter?: duration,
  also?: [{ sentinel: text, details?: any }],
}
```

`code` classifies the failure and `sentinel` names the error it is, which
the client turns into the Workflow SDK error the runtime checks for, or into
a `WorkflowWorldError` when the table names none. `sdkCode` is the `code` the
SDK gives that error, which the client's error has too.

A failure that is several errors at once names the first in `sentinel` and
the rest in `also`, in this table's order. A client reports a failure as each
error it names, so an SDK error named in `also` is reported too. `details`
holds the fields of an error that has some, as a map with lower camel case
keys.

| Sentinel | Code | SDK error | SDK code | Status | Details |
| --- | --- | --- | --- | --- | --- |
| `start_unconfirmed` | `internal` | | | | |
| `workflow_not_registered` | `not_found` | | | | |
| `run_not_found` | `not_found` | `WorkflowRunNotFoundError` | | | |
| `step_not_found` | `not_found` | | | | |
| `event_not_found` | `not_found` | | | | |
| `hook_not_found` | `not_found` | `HookNotFoundError` | | | `token` |
| `event_invalid` | `invalid_argument` | | | | |
| `lock-request-mismatch` | `invalid_argument` | | `lock-request-mismatch` | 422 | |
| `lock-acquired-without-lock-created` | `invalid_argument` | | `lock-acquired-without-lock-created` | 422 | |
| `lock-not-held` | `invalid_argument` | | `lock-not-held` | 422 | |
| `lock-call-unknown` | `invalid_argument` | | `lock-call-unknown` | 422 | |
| `wait_completion_out_of_band` | `conflict` | | `wait-completion-in-band-only` | | |
| `entity_conflict` | `conflict` | `EntityConflictError` | | | |
| `run_not_supported` | `invalid_argument` | `RunNotSupportedError` | | | `runSpecVersion`, `worldSpecVersion` |
| `attribute_invalid` | `invalid_argument` | `AttributeValidationError` | | | |
| `too_early` | `too_early` | `TooEarlyError` | | | `retryAfter`, and on a lock claim `retryAt`, `lockTick`, `lockHandoffs` |
| `run_already_exists` | `conflict` | `EntityConflictError` | | | |
| `run_expired` | `conflict` | `RunExpiredError` | `run-expired` | 410 | `runId`, `runStatus`, `expiredAt` |
| `step_not_startable` | `conflict` | | | | |
| `stream_closed` | `conflict` | | | | |
| `stream_expired` | `not_found` | `StreamExpiredError` | `stream-expired` | 410 | `runId`, `streamId`, `expiredAt` |
| `hook_conflict` | `conflict` | `HookConflictError` | | | `token`, `runId` |
| `start_hook_rejected` | `invalid_argument` | | `START_HOOK_ADMISSION_REJECTED` | | |
| `start_hook_disabled` | `invalid_argument` | | `START_HOOK_ADMISSION_DISABLED` | | |
| `hook_not_active` | `conflict` | | | | |
| `hook_force_claimed` | `conflict` | `HookForceClaimedError` | | | `token`, `runId`, `hookId` |
| `in_band_superseded` | `conflict` | `InBandSupersededError` | `in-band-superseded` | 412 | `seq`, `seqInBand` |
| `run_cancelled` | `conflict` | | | | |
| `resume_not_queued` | `internal` | | | | |
| `webhook_request_too_large` | `invalid_argument` | | | | |
| `deployment_unavailable` | `internal` | | | | |
| `deployment_mismatch` | `internal` | | | | |
| `corrupted_event_log` | `internal` | | | | |
| `delete_data_invalid` | `invalid_argument` | | | | |
| `usage_unavailable` | `unimplemented` | | `USAGE_UNAVAILABLE` | | |
| `usage_read_failed` | `internal` | | `USAGE_READ_FAILED` | | |
| `unsupported` | `unimplemented` | | | | |
| `throttled` | `resource_exhausted` | `ThrottleError` | | | |
| `cancelled` | `cancelled` | | | | |
| `deadline_exceeded` | `deadline_exceeded` | | | | |

A failure with no sentinel has the code `invalid_argument` for a request the
server could not decode or route, such as an unknown method. Any other has
the code that fits it, or `internal`, and in `sdkCode` the SDK's code when
the World gave one, such as `batch-earlier-position-failed`. `retryAfter` is
set for `throttled` and `too_early` when the World said how long to wait.
`conflictingRunId` repeats the `runId` of a `hook_conflict`.

A server sends `status` for the errors with one in the table. A client
reports a failure with that HTTP status, or without one with its code's:
`not_found` 404, `invalid_argument` 400, `conflict` 409, `unimplemented` 501,
`resource_exhausted` 429, `too_early` 425, `cancelled` 499,
`deadline_exceeded` 504, and 500 otherwise.

### The handshake

A client calls `world.spec` before any other method. Its answer is a
`Spec`:

```
world.spec() -> {
  rpcVersion: uint,
  specVersion: uint,
  deploymentId: text,
  environment: text,
  capabilities: { ... },
  features: {
    analytics: bool,
    setAttributes: bool,
    deleteData: bool,
    regionalRunIds: bool,
    createBatch: bool,
    getMany: bool,
    cancelMany: bool,
    eventsFeed: bool,
    maxQueueDelayMs?: uint,
  },
}
```

- `specVersion` is the Workflow SDK spec version of the runs the World
  creates, which the client reports as its World's `specVersion`.
- `deploymentId` is the World's deployment when it answered. A client
  without a deployment of its own reads the current one with
  `world.getDeploymentId`, since the server can be redeployed.
- `environment` is the World's environment, such as `production`, which a
  client records on the runs it starts; empty when the World has none.
- `capabilities` are Workflow SDK World capabilities, in the SDK's names and
  shapes (`WorldCapabilities` in `@workflow/world`): `hookRetention` and
  `atomicStartHook` are `{active: bool}`, the others are booleans. The client
  uses them as its World's capabilities, read with the SDK's
  `parseWorldCapabilities`, which drops what it does not know. A server leaves
  out, and a client ignores, those the RPC cannot carry: `invoke`,
  `experimental_queueHold`, `dynamicWorkflowCode` and `resolvedHookResume`.
- `features` names the optional parts of the RPC the server serves. The
  client builds the matching World members only for those that are set:
  - `analytics`: the `analytics.*` methods and `world.analytics`.
  - `setAttributes`: `runs.setAttributes` stores attributes. Without it the
    World has no attribute writes.
  - `deleteData`: `runs.deleteDataMany`.
  - `regionalRunIds`: run IDs carry a region, and the client asks
    `world.createRunId` for them.
  - `createBatch`: the client writes a run's events with
    `events.createBatch`. Without it the client writes them one at a time.
  - `getMany`: `runs.getMany`. Without it the client reads the runs one at
    a time with `runs.get`.
  - `cancelMany`: `runs.cancelMany`. Without it the client cancels the runs
    one at a time.
  - `eventsFeed`: the event feed route. Without it the client's World has
    no live feed of a run's events.
  - `maxQueueDelayMs`: the furthest ahead the World's queue accepts a
    message; absent or 0 for no limit.

  A server sets `createBatch`, `getMany`, `cancelMany` and `eventsFeed` only
  when its World has the method itself. A call the World does not support, such as the
  method of an unset flag, fails with `unsupported`. A client chooses by the
  flags alone, never from an error: a server that sets one and then refuses
  its call fails the call.

### Methods

Every method below is required unless a feature names it. Type names are
those of the records under Records.

**World**

| Method | Input | Output |
| --- | --- | --- |
| `world.spec` | none | the handshake |
| `world.getDeploymentId` | none | text |
| `world.resolveLatestDeploymentId` | none | text |
| `world.createRunId` | `{region, runId?}` | a run ID |

`world.resolveLatestDeploymentId` answers the World's newest deployment, or
its own when it has no deployment affinity. `world.createRunId` answers a new
run ID in `region`, the World's own when empty, or `runId` tagged with the
region when the client made the ID.

**Runs**

| Method | Input | Output |
| --- | --- | --- |
| `runs.get` | `{runId, resolveData}` | `Run` |
| `runs.list` | `{workflowName, status: [text], pagination, resolveData}` | `PaginatedResponse<Run>` |
| `runs.getMany` | `{runIds: [text], resolveData}` | `[Run or null]`, with `features.getMany` |
| `runs.waitForTerminalStatus` | `{runId, timeout: duration, resolveData}` | `Run` |
| `runs.cancelMany` | `{runIds: [text], cancelReason?}` | `{summary, results}`, with `features.cancelMany` |
| `runs.setAttributes` | `{runId, changes: [{key, value?}], writer?: {type, stepId?, attempt?}, allowReservedAttributes}` | `{attributes: {text: text}}`, the run's attributes after the changes |
| `runs.deleteDataMany` | `{runIds: [text]}` | `{summary, results}` |
| `runs.getEncryptionKey` | `{runId, deploymentId}` | bytes, or null when the run is not encrypted |

`runs.waitForTerminalStatus` holds the request until the run ends or
`timeout` passes, then answers the run as it is. A server caps `timeout` at
30 seconds; a client that waits longer calls again. `resolveData` is `"all"`
or `"none"`, which leaves out payloads; empty is `"all"`. An event read may
also ask for `"skip-step-inputs"`, `"all"` with which a World may leave out
the step inputs of `step_created` and `step_started` events, as a replay
doesn't read them. A server reads any other value as `"all"`.

`runs.getMany` answers one entry per ID, in their order, null for an ID
of no run. `runs.cancelMany` writes `run_cancelled` for up to 500 distinct
runs and does not notify their parents: the caller resumes the completion
hook of each cancelled run's parent, once. Its `summary` counts
`requested`, `cancelled`, `alreadyCancelled`, `notCancellable`, `notFound`
and `failed`, and each of its `results` is `{runId, outcome, status?,
code?, retryable?}`, in the order of `runIds`. Without `features.getMany`
a client reads the runs with `runs.get`, and without `features.cancelMany`
it cancels each run with a `run_cancelled` of its own.

`deleteDataMany`'s `summary` counts `requested`, `deleted`,
`alreadyDeleted`, `skipped`, `notCreated`, `notFound` and `failed`, and each
of its `results` is `{runId, outcome, reason?, status?, code?, retryable?}`.

**Steps**

| Method | Input | Output |
| --- | --- | --- |
| `steps.get` | `{runId, stepId, resolveData}` | `Step` |
| `steps.list` | `{runId, pagination, resolveData}` | `PaginatedResponse<Step>` |

**Events**

| Method | Input | Output |
| --- | --- | --- |
| `events.create` | `{runId, event: EventWrite, options: EventOptions}` | `EventResult` |
| `events.createBatch` | `{runId, inBand, expectedSeqInBand?, eventCount?, events: [EventWrite]}` | `EventBatchResult` |
| `events.get` | `{runId, eventId, resolveData}` | `Event` |
| `events.list` | `{runId, pagination, resolveData}` | `PaginatedResponse<Event>`, `snapshot: {seq, seqInBand}` and `maxEvents?` |
| `events.listByCorrelationId` | `{runId, correlationId, pagination, resolveData}` | `PaginatedResponse<Event>` |

`events.create` with a `run_created` creates its run, as the Workflow SDK's
`events.create` does: the event's `data` is the run's creation, a
`RunCreation` without its `runId`. An empty `runId` creates the
run under a new ID, and a `specVersion` of 0 creates it at the World's. A
`run_started` whose `data` holds the run's creation creates the run when its
`run_created` never landed.

**Hooks**

| Method | Input | Output |
| --- | --- | --- |
| `hooks.get` | `{hookId, resolveData}` | `Hook` |
| `hooks.getByToken` | `{token, resolveData}` | `Hook` |
| `hooks.list` | `{pagination, runId, resolveData}` | `PaginatedResponse<Hook>` |

**Queue**

| Method | Input | Output |
| --- | --- | --- |
| `queue.queue` | `{queueName, message: QueuePayload, opts?: QueueOptions}` | `{messageId}` |
| `queue.queueBatch` | `{queueName, items: [{message: QueuePayload, opts?: QueueOptions}]}` | `[{messageId, error?, retryable?}]` |

The inputs are the Workflow SDK's `queue(queueName, message, opts)`
arguments, which the server's World queues as they are and delivers back
unchanged (see Deliveries).

`queue.queueBatch` answers one result per item, in order: the message's ID,
or the error it was refused with and whether sending it again may store it.
A message stored without an ID has an empty one.

**Locks** (capability `lockTicks`)

| Method | Input | Output |
| --- | --- | --- |
| `locks.tick` | `{id, deploymentId}` | `{lockHandoffs: [LockHandoff], next?: LockTickRef}` |

`locks.tick` runs one of the World's lock ticks, which a delivery of a
`LockTickPayload` asks for: it hands freed lock slots to waiting runs and
names the next tick, if any.

**Streams**

| Method | Input | Output |
| --- | --- | --- |
| `streams.write` | `{runId, name, chunk: bytes}` | `{}` |
| `streams.writeMulti` | `{runId, name, chunks: [bytes], writerId?, chunkSeq?}` | `{dedupe?}`, see [the stream socket](#the-stream-socket) |
| `streams.close` | `{runId, name}` | `{}` |
| `streams.getChunks` | `{runId, name, cursor, startIndex, limit, wait: duration}` | `{data: [{index, data: bytes}], cursor, hasMore, done, retryAfter: duration}` |
| `streams.getInfo` | `{runId, name}` | `{tailIndex, done}` |
| `streams.list` | `{runId}` | `[text]` |

`streams.getChunks` reads after `cursor`, or from `startIndex` when the
cursor is empty. A negative `startIndex` counts back from the stream's end.
The answer's `cursor` continues after its chunks even when `hasMore` is
false, so a reader of an open stream passes it back. It is empty only when
nothing was read and there was no cursor or `startIndex` to go on from.
When no chunk is there yet and the stream is not done, it holds the request
until a chunk arrives or `wait` passes, then answers an empty page. A server
caps `wait` at 30 seconds. `retryAfter` asks the reader to wait that long
before it reads again after an empty page. `limit` 0 is the World's default.
`tailIndex` is -1 for a stream without chunks.

**Analytics** (feature `analytics`)

`analytics.runs.get`, `analytics.runs.list`, `analytics.attributes.list`,
`analytics.steps.get`, `analytics.steps.list`, `analytics.events.get`,
`analytics.events.getMany`, `analytics.events.list`,
`analytics.events.listByCorrelationId`, `analytics.hooks.get`,
`analytics.hooks.list`, `analytics.waits.get` and `analytics.waits.list`
take and answer the Workflow SDK's `Analytics` inputs and records, under the
naming rules above. The `status` of `analytics.runs.list` is a list of
statuses; a World that filters by one refuses more with `invalid_argument`.

**Usage**

| Method | Input | Output |
| --- | --- | --- |
| `analytics.usage.getRun` | `{runId}` | `RunUsageAggregates` |

The output is the Workflow SDK's `RunUsageAggregates`, which the client turns
into a `RunUsage` with the SDK's `buildRunUsage`:

```
{
  runId, status, workflowName,
  eventGroups: [{eventType, events, bytes}],
  stepGroups: [{stepName?, steps, events, created, started, completed, failed, retries, restarts, bytes}],
  hookGroups: [{hookId, token?, events}],
  streamBytes,
  calls: {wait},
  dataPurged,
}
```

`eventGroups` count the events other than steps' by type, and `stepGroups`
the steps' events by step name. `bytes` adds up the payloads each event
carries; `restarts` counts, per step, its starts after the first, up to its
retries; `calls.wait` counts distinct waits. A World that cannot count a run
fails with `usage_unavailable`, and a count that failed with
`usage_read_failed`.

### Client operations

Starting, cancelling and waking a run and resuming a hook are not methods:
the client does each with the World methods above, as the Workflow SDK's
`start`, `cancelRun`, `wakeUpRun` and `resumeHook` do.

### Records

```
PaginatedResponse<T> = {data: [T], cursor, hasMore}

pagination = {cursor, limit, sortOrder}       sortOrder "asc", "desc" or ""

Run = {
  runId, workflowName, status, input: bytes, output: bytes, error: bytes,
  errorCode, attributes: {text: text}, deploymentId, encryptionPublicKey,
  specVersion, createdAt: time, updatedAt: time,
  startedAt?: time, completedAt?: time, executionContext: {text: any},
  expiredAt?: time, startHook?: StartHook,
}

StartHook = {token, hookId?, tokenRetentionUntil?: time, metadata?: bytes}

Step = {
  runId, stepId, stepName, status, input: bytes, output: bytes,
  error: bytes, attempt, specVersion, createdAt: time, updatedAt: time,
  startedAt?: time, completedAt?: time, retryAfter?: time,
}

Event = {
  runId, eventId, eventType, correlationId, data: bytes, createdAt: time,
  occurredAt?: time, consumedThrough?, specVersion, resumeId,
}

Hook = {
  runId, hookId, token, metadata: bytes, isWebhook, isSystem,
  tokenRetentionUntil?: time, claimedFrom?: {runId, hookId, workflowName?,
  deploymentId?, runSpecVersion?}, specVersion, createdAt: time,
  resumeCapabilities?: {hookResumeDedupVersion},
  resumeContext: {deploymentId, workflowName, encryptionPublicKey,
  runSpecVersion, workflowCoreVersion, nodeVersion, traceCarrier},
}

Wait = {
  waitId, runId, status, resumeAt?: time, completedAt?: time,
  createdAt: time, updatedAt: time, specVersion,
}

RunCreation = {
  runId, workflowName, input: bytes, attributes, deploymentId,
  encryptionPublicKey, executionContext, startHook?: StartHook,
  allowReservedAttributes,
}

EventWrite = {
  eventType, correlationId, data: bytes, occurredAt?: time,
  consumedThrough?, specVersion,
}

EventOptions = {
  eventCount?, sinceCursor, resolveData, inBand, expectedSeqInBand?, resumeId,
  resumePayloadDigest, afterStepBody, stepCreatedAt?: time, skipPreload,
  replayDivergenceCount?, replayDivergenceEventIds?: [string],
}

EventResult = {
  event?: Event, run?: Run, step?: Step, hook?: Hook, wait?: Wait,
  stepCreated, allocated?, maxEvents?, events?: [Event],
  hasMore?, lockHandoffs?: [LockHandoff], lockTick?: LockTickRef,
}

LockHandoff = {runId, correlationId, fencingToken, workflowName?, deploymentId?}

LockTickRef = {id, at: time}

EventBatchResult = {
  results: [{status, error?, message?, failure?: RPCError, event?, run?, step?, wait?}],
  allocated?, events?: [Event], hasMore?,
}

QueuePayload = WorkflowInvokePayload | HealthCheckPayload | LockTickPayload

WorkflowInvokePayload = {
  runId, runSpecVersion?, recovery?, traceCarrier?: {text: text},
  replayDivergence?: {eventId, count}, deploymentMismatchRetryCount?,
  waitContinuation?: {correlationId, attempt, resumeAtMs?, hopAtMs?},
  completeWaits?: [text], stepId?, stepName?, stepAttempt?, stepResent?,
  stepCreatedEventId?, stepCreatedAt?: time, runInput?: RunCreation,
  hookInput?, stepInput?: {input: bytes}, runContext?,
}

HealthCheckPayload = {__healthCheck: true, correlationId, probeRunId?}

LockTickPayload = {__lockTick: true, id, deploymentId}

QueueOptions = {
  deploymentId?, idempotencyKey?, delaySeconds?: float,
  retentionSeconds?: float, specVersion?,
}
```

`eventCount` and `expectedSeqInBand` on writes are the counts the writer
expects the run's log to be at, which the World fences an `inBand` write on.
An `inBand` write without `expectedSeqInBand` fails with `invalid_argument` and
writes nothing.

A batch item's `status` is 200, or for an event that was refused the status a
single write would have failed with. `failure` is then that write's error,
`message` its message, and `error` its `sdkCode`, or its `code` when it has
none.

`allocated` is the slots a write took, which the writer advances its fence
by; when it is absent the writer infers it.

## Stream reads

A stream is read with
`GET {base}/rpc/streams.read?runId={runId}&name={name}&startIndex=N`.
`startIndex` defaults to 0 and is negative to count back
from the stream's end. The server answers 200 and a body that it writes as
chunks arrive, a sequence of frames:

```
frame = u32_be(meta_len) || cbor(meta) || u32_be(body_len) || body
```

| Meta | Body | Meaning |
| --- | --- | --- |
| `{type: "chunks", index, numChunks}` | the chunks, each `u32_be(len) \|\| bytes` | chunks from `index` on |
| `{type: "end"}` | empty | the stream is closed and every chunk was sent |
| `{type: "error", error: RPCError}` | empty | the read failed; the body ends |
| `{type: "ping"}` | empty | sent while no chunk arrives, at most 15 seconds apart |

A reader buffers frames, which may be split across or packed into network
reads. A body that ends without `end` or `error` was cut off: the reader
reads again with `startIndex` one past the last chunk it received.

## The event feed

With `features.eventsFeed`, a run's events are followed with
`GET {base}/rpc/events.subscribe?runId={runId}&afterSlot=N`, with the RPC's
authentication. `afterSlot` defaults to 0. The server answers
200 and a body of frames in the stream read's encoding:

| Meta | Body | Meaning |
| --- | --- | --- |
| `{type: "events"}` | a CBOR array of `Event` records | the run's next events, in slot order, each once |
| `{type: "ping"}` | empty | sent while no event arrives, at most 15 seconds apart |
| `{type: "error", error: RPCError}` | empty | the feed failed; the body ends |
| `{type: "end"}` | empty | the World's feed ended; the body ends |

The first `events` frame starts after slot `afterSlot`. A body that ends
without `end` or `error` was cut off. The feed is best effort: a reader
does not read again, and reads the run's log for what the feed did not
carry. A server whose World has no feed answers the route with an `error`
frame of an `unsupported` error.

## The stream socket

A writer that writes a stream many times may hold a WebSocket at
`GET {base}/rpc/streams.writeSession?runId={runId}&name={name}&writerId={id}`.
`writerId` is required. Every message is a binary frame in the stream read's
encoding:

- A write is `{type: "write", reqId, chunkSeq, numChunks, writerId?}` with
  the chunks in the body. `chunkSeq` is the writer's count of the chunks it
  sent before.
- A close is `{type: "close", reqId}` with an empty body. It closes the
  stream for every writer.
- The server answers each request with `{type: "write_ack", reqId, dedupe?}` or
  `{type: "close_ack", reqId}`, or `{type: "error", reqId, status, message,
  retryAfter}`, and may send `{type: "drain", reason, graceMs}` before it
  closes the socket.
- A 429 error did not apply: the writer sends the request again, under a
  new `reqId`, after `retryAfter`, a number of seconds as text or an HTTP
  date, and through the RPC once it has waited 30 seconds in all.
- A writer sends at most 1000 chunks and 1 MiB of chunk bytes in one write;
  a larger chunk goes alone.
- A client opens the socket in the background, and writes through the
  `streams.*` methods until it is open, after the server declines or drains
  it, and after it fails. A server without the socket declines it by refusing
  the upgrade, and the client opens none for the next five minutes. It may
  open another after the server drains, closes or loses one, but not with the
  authorization a drain for `auth_expiry` ended.
  A close the socket loses is sent again through the RPC, which is harmless
  since a close can be repeated.

A server may store a repeated write once. For a write that names its
`writerId`, on the socket or in `streams.writeMulti`, it keeps how many chunks
the writer has stored in the stream, in the transaction that appends them, and
appends only the chunks past that count. It answers `dedupe: "applied"`, or
`dedupe: "duplicate"` when it had stored them all. It accepts a `chunkSeq`
past its count. A server that does not do this leaves `dedupe` out.

A write's outcome is unknown when no answer came or a 5xx did. Once the server
has answered one of the writer's writes with a `dedupe`, the client sends such
a write again through the RPC with the same `writerId`, `chunkSeq` and chunks,
up to 4 times: at once, then after 500 ms, doubling, starting none after 15
seconds. Before that, or when no attempt settles it, the write fails the
writer.

## Deliveries

The server's World pushes each delivery of an executing app's runs to the
app's flow route, such as `https://app.example.com/.well-known/workflow/v1/flow`,
which serves flow and step deliveries. The request is the Workflow SDK's
local queue delivery:

- `POST` with the bearer token, when there is one.
- The body is the queued message as JSON, as the Workflow SDK's JSON
  transport writes it, so any SDK's flow route reads any client's
  messages. Byte values are written as
  `{"__type":"Uint8Array","data":"<base64>"}`, times as Unix milliseconds,
  and `runInput.startHook.tokenRetentionUntil` as `JSON.stringify` writes a
  `Date`. `queue-message.json` holds one with every field a runtime reads.
- Headers: `x-vqs-queue-name`, `x-vqs-message-id`, `x-vqs-message-attempt`,
  `x-vqs-message-delivery-count` and `x-vqs-message-created-at` (RFC 3339).

The app answers JSON. `{"timeoutSeconds": n}` asks for the message again
after `n` seconds, where 0 hands the delivery off at once; a server caps the
delay at 15 minutes. Any other 2xx answer acknowledges the message. Any
other status, or a request that fails, is a failure the server retries as its
queue retries failures; 401 means the token is not the app's.

The client's `createQueueHandler(prefix, handler)` is the app's route: it
refuses a request that is not a POST with 405, one without the token, or that
its `authorizeDelivery` option refuses, with 401,
and one without `x-vqs-queue-name` or `x-vqs-message-id`, or whose queue is
not under `prefix`, with 400. It answers `{"timeoutSeconds": n}` when the
handler asks for the message again, `{"ok": true}` when it is done, and 500
when the handler throws.

### Deployments

A client can name the deployment it runs, such as its image tag or commit,
with the `deploymentId` option or `WORKFLOW_REMOTE_DEPLOYMENT_ID`. Its
World's `getDeploymentId()` then returns it, so the runs it starts record it
and their messages are addressed to it. Without one, `getDeploymentId()`
asks the server with `world.getDeploymentId`.

A server that posts each delivery to the flow route of the deployment the
message is addressed to declares `deploymentAffinity` in the handshake. The
app's runtime then replays a run only on the deployment the run records,
re-queueing a delivery that reaches another deployment to the run's, and
the server addresses the hook resumes and wakes it queues to the run's
deployment. A message addressed to no deployment, such as one for a run that
recorded none, goes to the route the server chose for it, normally the latest
deployment's. A server without `deploymentAffinity` posts every delivery to
one route and leaves runs unpinned.

## Webhooks

A webhook's URL is the Workflow SDK's: the app's base URL followed by
`/.well-known/workflow/v1/webhook/{token}`. The app serves that route and
reaches the hook through the RPC like any other World call, so a server
serves no webhook route. The hook token in the URL authorizes a request,
which needs no bearer token. A request resumes the webhook's hook with a
Workflow SDK `Request` whose body is a byte stream of the run. The app
answers as the
webhook's metadata says: 202 Accepted, the static `Response` it names, or,
with `respondWith: "manual"`, the `Response` a step writes for the request.
It answers 404 when no active webhook holds the token and 413 when the body
exceeds 128 KiB.
