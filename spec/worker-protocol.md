# Worker protocol

How one delivery executes. Types are in `crates/protocol/src/worker.rs`.
This is a draft (`PROTOCOL_VERSION` 0): messages change freely until the
first bindings run on it.

## Parties

- **Core**: a sans-IO state machine, one per delivery. It owns every rule of
  execution and does no I/O: no clocks, threads, randomness, network or files,
  and no calls into user code.
- **Host**: the binding's driver loop. It starts the machine, makes the World
  calls it asks for, and passes activations and step invocations to the SDK.
  It is the only party that talks to the World: in process, or over the World
  RPC.
- **SDK**: the language-facing library. It runs workflow code and step
  functions, converts its language's values to and from devalue text, and
  keeps workflow code deterministic in its language's way.

The core is the only party that decides anything about a run. The host and
SDK only carry out what it asks for, so every language executes runs the same
way.

## The loop

```text
machine = start(DeliveryStart)
loop:
  match machine.next():
    Effects{effects}  -> for each effect (concurrently if wanted):
                           result = world.call(effect.call)
                           machine.send(EffectCompleted{id, result})
    Activate(act)     -> sdk.activate(act)             // may call machine.command(..)
                         machine.send(Yield{result})
    RunStep(step)     -> outcome = sdk.run_step(step)
                         machine.send(StepCompleted{outcome})
    Done{outcome}     -> ack, redeliver or fail the message; stop
```

- Every `HostMessage` carries the host's `now`. That is the core's only
  clock.
- `DeliveryStart.entropy` is 32 random bytes from the host. The core seeds
  the nonces and ephemeral keys of the payloads it encrypts from it, which
  keeps it free of randomness of its own. Workflow code's randomness comes
  from the run's seed instead, the same on every replay.
- `DeliveryStart.registry` lists the workflows and steps the SDK registered,
  with each step's `maxRetries`. The core fails a run of an unregistered
  workflow, or a step of an unregistered name, without activating the SDK.

## Over the C ABI and wasm

Hosts outside Rust drive the machine through `crates/ffi`, whose header is
`crates/ffi/include/workflow_native.h`; `crates/wasm` exports the same
functions from a module with no imports. One session holds one delivery:

| Call | Does |
|---|---|
| `wfn_delivery_new(format)` | Creates a session. Format 0 is CBOR, 1 JSON. |
| `wfn_delivery_start(session, input, len)` | Starts the delivery from a `DeliveryStart`. |
| `wfn_delivery_send(session, input, len)` | Answers with a `HostMessage`. |
| `wfn_delivery_next(session)` | Writes the current `Next` again. |
| `wfn_delivery_output(session)`, `wfn_delivery_output_len(session)` | The output of the last call. |
| `wfn_delivery_free(session)` | Frees the session. |
| `wfn_alloc(len)`, `wfn_free(ptr, len)` | wasm only: memory for the host's input. |

- `start`, `send` and `next` write the machine's `Next` to the output when
  they succeed, so each answer costs one call.
- Every call returns a status: 0 succeeded, 1 the input did not decode, 2
  the machine refused the message (`ProtocolError`), 3 the call was out of
  order or its arguments invalid, 4 the core panicked. On 1 to 3 the output
  holds the error as UTF-8 text and the session stays usable. After 4 the
  session holds no delivery. In wasm a panic traps instead.
- Input buffers stay the caller's. The output belongs to the session and
  stays valid until its next call.
- Integers cross as CBOR integers, timestamps included. A host whose
  encoder writes large integers as floats (cbor-x does past 32 bits)
  converts them first, or uses JSON.
- Commands cross one per call. A call costs decoding its message and
  encoding the next, not the crossing, which takes nanoseconds, so batching
  them would save nothing.

## Activations and commands

An activation holds jobs in event-log order. The SDK applies them one at a
time: after each job it lets the workflow code that job unblocks run until it
blocks again, then applies the next job. That way concurrent awaits (`all`,
`race`, select) resolve in the order the log recorded, in every language. The
first job of every activation is `StartWorkflow`: each delivery replays the
workflow from its start.

Every job carries `at`, the replay clock. Workflow code that reads the time
sees the `at` of the last job applied, starting at the run's creation time.
Workflow code never reads the host's real clock.

As the workflow runs, the SDK sends a `Command` for each durable operation,
in the order the code reaches it, and gets a `CommandReply` at once:

| Command | Reply | Later job |
| --- | --- | --- |
| `ScheduleStep{name, input, inline}` | `StepScheduled{stepId}` | `ResolveStep` |
| `Sleep{until}` | `WaitScheduled{waitId}` | `FireWait` |
| `CreateHook{token?, metadata, webhook, force, tokenRetentionUntil}` | `HookCreated{hookId, token}` | `HookReceived` (any number), `HookConflict`, `HookClaimed` |
| `DisposeHook{hookId}` | `Ok` | — |
| `SetAttributes{changes}` | `Ok` | — |
| `Random{len}` | `Random{bytes}` | — |

Commands are synchronous because workflow code needs the answers straight
away (a hook's token, a step's ID, random bytes), and because every ID comes
from the run's seed in declaration order.

When the SDK can make no more progress, it yields:

- `Blocked`: it waits on jobs it has not received.
- `Completed{output}`: the workflow returned.
- `Failed{error}`: the workflow threw or returned an error.
- `Stopped`: the SDK stopped after a `Diverged` reply.

Within one delivery the core may activate the workflow again with more jobs:
for example, after it runs a step inline.

### Replay and divergence

The core matches each command against the log by correlation ID. A command
whose ID the log has already declared must agree with the declaration: same
kind, and for a step, the same name. A command the log has not declared is
new, and the core records it when the workflow yields.

A mismatch is a divergence: the code is not deterministic, or it changed under
a running run. The core replies `Diverged`, the SDK stops running workflow
code and yields `Stopped`, and the delivery ends. The core queues a recovery
delivery that replays from a fresh read of the log. After 3 recoveries
diverge, it fails the run with `errorCode` `REPLAY_DIVERGENCE`.

An SDK must make its workflow code reach the same commands in the same order
on every replay:

| SDK | How |
| --- | --- |
| JavaScript | The Workflow SDK's sandbox, with deterministic `Date`, `Math.random` and `crypto` backed by the replay clock and `Random` |
| Go | The `workflowcheck` vet analyzer; time and randomness through the workflow package |
| Rust | A single-threaded executor polled in a fixed order; time and randomness through the SDK |
| Swift | A custom serial executor for workflow tasks; time and randomness through the SDK |

## Flow deliveries

A flow delivery (a message without `stepId`) is the run's orchestrator. Its
writes are **in-band**: fenced by the run's in-band count, so when two flows
of a run overlap, the World refuses the later writer.

1. Read the run and its log. A first delivery carries the run's creation, so
   it doesn't need to read the log.
2. Stop without running code when:
   - the run is terminal;
   - the run's spec version is newer than the core's;
   - or, with deployment affinity, the run is pinned to another deployment.
     The core re-routes the message there, up to 3 times, then fails the run.
3. Append `run_started` on the run's first flow.
4. Activate the workflow with the jobs the log resolves.
5. When it yields `Blocked`:
   1. Append the new declarations (`step_created`, `wait_created`,
      `hook_created`, `attr_set`) as one in-band batch.
   2. Then either run steps inline (below), or queue a step message for each
      new step and a timer message for each new wait.
6. When it yields `Completed` or `Failed`, append `run_completed` or
   `run_failed` in-band. Steps the workflow declared but never awaited are
   still recorded, as the SDK records them.
7. End with `Ack`.

When the World refuses an in-band write because another flow wrote first,
the delivery ends with `Redeliver{after: 1000}` without retrying the write.

### Inline steps

A flow may run new steps itself instead of queueing them, within
`Limits.maxInlineSteps` and `maxInlineStepsDuration`. An inline step's first
`step_started` creates it, with no `step_created`. The core sends
`RunStep{inline: true}` with the input as recorded, writes the result, and
activates the workflow again with the `ResolveStep`.

`runAheadDepth` lets the core hand results to the workflow before their
writes land. An inline attempt that fails with a retry hands the step to step
deliveries for good. A flow that finds an inline attempt started without a
result (its delivery stopped) runs the next attempt.

### Waits

A wait is armed by a timer message `notBefore` its `resumeAt`. A timer due
further ahead than the World's `maxQueueDelay` is reached in hops, each a
timer message with a `waitContinuation`. The flow that the due timer starts
appends `wait_completed` and activates `FireWait`.

### Hooks

`CreateHook` declares a hook that claims its token when its `hook_created`
lands. Payloads sent to the token are appended out-of-band as
`hook_received`, and each one queues a flow that activates `HookReceived`:

- A taken token gets a `hook_conflict` from the World, which activates
  `HookConflict`.
- A forced claim takes the token from the run that holds it. The core of
  that run activates `HookClaimed`.

Retention keeps a token reserved after its run ends.

## Step deliveries

A step delivery (a message with `stepId`) runs one attempt of one step, by
name, without replaying the workflow, as the Workflow SDK's step handler
does. Its writes are **out-of-band**. The core is in `crates/core/src/step.rs`.

A step's retries come from its registration (`Registry.steps[].maxRetries`,
3 when unset), never from the call that scheduled it, so a step delivery
knows them without the workflow.

1. Read the run (`runs.get`). A run that is not `running` ends the delivery
   with `Ack`.
2. Read the whole log (`events.list`, page by page) and the run's key
   (`runs.encryptionKey`), the first page and the key together.
3. Decide from the log, in order:

   | Log shows | Delivery |
   | --- | --- |
   | `run_completed`, `run_failed` or `run_cancelled` | `Ack` |
   | `step_completed` or `step_failed` for the step | queue a flow, `Ack` |
   | the step's last event is a `step_retrying` whose `retryAfter` is after `now` | `Redeliver` when it is due |
   | the next attempt (`step_started` count + 1) above `maxRetries + 1` | `step_failed`, queue a flow, `Ack` |
   | a message past `maxDeliveries` (48) whose step shows no activity for an hour | `step_failed`, queue a flow, `Ack` |
   | otherwise | run the next attempt |

   An event of the run that ended it ends the delivery even while the run's
   status lags. Activity is a `step_created`, `step_started` or
   `step_retrying`, or a `retryAfter` within the hour.
4. Find the step's input in the event that created it: its `step_created`,
   or an inline step's first `step_started`. A step without one ends the
   delivery with `Retry`. An unregistered step gets `step_failed` without
   starting.
5. Append `step_started` with the attempt (and `stepCreatedAt` on the first
   attempt), then `RunStep` with the recorded input, opened from its
   envelope. `startedAt` is the first attempt's start.
6. Append the outcome the SDK returned:
   - `completed`: `step_completed` with the output;
   - `failed` and `fatal`: `step_failed` with the error;
   - `failed` on the last attempt: `step_failed` with a `FatalError`,
     `Step "<name>" failed after <n> retries: <message>`, whose cause is the
     step's error;
   - otherwise `step_retrying`, due at the error's `retryAfter`, or one
     second after `now`. A retry due after the step's message expires (7
     days after it was queued, 1 day for a step without retries, less 30
     minutes) fails the step instead, like the last attempt.
7. Queue a flow to consume the outcome (`queue.queue`, unkeyed), then `Ack`,
   or after `step_retrying`, `Redeliver` when the retry is due: a retrying
   step stays on its message until it ends.

`Redeliver` delays are whole seconds, at least one, as the SDK asks its
queue. A start the World throttles (`throttled` or `too_early`) redelivers
after the time the World names. A write the World refuses because the run
ended (`run_expired`) ends the delivery with `Ack`. Any other failed World
call ends it with `Retry`.

Outputs and errors are wrapped in the run's envelope: encrypted when the run
has a key, and compressed from spec version 5.

go-workflow replays the workflow to reach the step. Its Go binding will
register steps by name instead.

## Errors the core writes

Some failures are the core's own: attempts used up, deliveries exceeded,
replay divergence, unregistered workflow or step, maximum events exceeded.
For these, the core writes error payloads in the SDK's error format, so it
carries a small devalue encoder for errors. Every other value comes from the
SDK as an `EncodedValue`.

When the core's error wraps an SDK value, such as the error of a step's last
attempt, it splices that value in as its cause: it appends the value's
devalue items and shifts the indices they hold, copying everything else as
written. The result reads back as the SDK's own wrapper does, though its
bytes differ where the SDK would have shared equal strings between the two.

## Delivery outcomes

- `Ack`: done.
- `Redeliver{after}`: deliver the same message again. Zero is a handoff,
  which doesn't count as an attempt.
- `Retry{message}`: the delivery failed. The World retries it as its queue
  retries failures.

## What a binding implements

- **Host**:
  - the loop above;
  - mapping `WorldCall` to its World. Where a World keeps event data in the
    SDK's JSON (payloads in base64, times as ISO 8601 strings), the host
    converts it to the protocol's form and back. `hosts/go` does this for
    go-workflow's Worlds;
  - the queue consumer that turns deliveries into `DeliveryStart` and
    outcomes into acks.
- **SDK**:
  - workflow and step registration;
  - value conversion to and from devalue text;
  - the executor that applies jobs and sends commands;
  - the user-facing API.

## Open questions

- **Step deliveries without a log read.** The SDK skips the log on a
  message's first delivery and carries small inputs on the message. The core
  always reads the log; carrying the input needs message fields first.
- **Step deliveries and run-level rules.** Deployment affinity for step
  messages and the lock rule (a retry after a held lock's lease passed fails
  with `LockLostError`) are not in the core yet. Locks are spec version 11.
- **Error stacks.** The SDK writes a stack on the errors it makes, and gives
  the wrapper of a step's last failure the step error's stack. The core
  writes none.
- **Cancellation.** Steps receive an abort signal in the SDK, and go-workflow
  has cancel contexts backed by streams. Next to settle: how a step learns its
  run was cancelled mid-attempt, and whether the host polls for it.
- **Streams.** Workflow and step code write to run streams. Writes from step
  code can go straight to the World, but those from workflow code need
  ordering rules.
- **Child runs and `start` from workflows.** The SDK starts child runs inside
  a step. Next to settle: whether the core needs a command for them, or they
  stay an SDK-level step.
- **Module size.** The wasm module is 1.26 MB, 309 KB with brotli. JSON
  support is a third of it, so a build with one format would be about
  860 KB. Decide whether JS hosts take JSON or CBOR, and whether to ship one
  format per build.
- **Decoding cost.** A call costs its message's decoding, and serde's
  flattened and internally tagged enums buffer each message before decoding
  it. Cheaper wire shapes would matter once flow deliveries replay long
  logs. `hosts/README.md` has the measurements.
- **Rollbacks.** go-workflow runs compensations registered by workflow code.
  The SDK has none today.
- **Telemetry.** Spans and step latency telemetry: which the core computes
  and which the host records.
- **`Result` encoding.** Results serialize as serde's `{"Ok": ...}` and
  `{"Err": ...}`. Decide whether to keep that or switch to tagged fields.
