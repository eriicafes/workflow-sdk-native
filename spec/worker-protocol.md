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
- `DeliveryStart.registry` lists the workflows and steps the SDK registered.
  The core fails a run of an unregistered workflow, or a step of an
  unregistered name, without activating the SDK.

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
| `ScheduleStep{name, input, maxRetries, inline}` | `StepScheduled{stepId}` | `ResolveStep` |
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
name, without replaying the workflow, as the Workflow SDK does. Its writes
are **out-of-band**.

1. Read the run and the step's events.
2. Stop when:
   - the run or the step is terminal;
   - or the step's retry is not due yet, in which case it redelivers at
     `retryAfter`.
3. If the step has used its attempts (`maxRetries + 1`), or its message is
   past the most deliveries, append `step_failed` with the core's own error
   and queue a flow.
4. Append `step_started` with the next attempt.
5. `RunStep` with the recorded input. Then append the result:
   - `step_completed` with the output;
   - `step_retrying` with `retryAfter`, either the error's time or one second
     after the attempt by default;
   - or `step_failed` when the error is fatal or this was the last attempt.
6. Queue a flow to consume the result, then `Ack`.

go-workflow currently replays the workflow to reach the step. Its Go binding
will register steps by name instead.

## Errors the core writes

Some failures are the core's own: attempts used up, deliveries exceeded,
replay divergence, unregistered workflow or step, maximum events exceeded.
For these, the core writes error payloads in the SDK's error format, so it
carries a small devalue encoder for errors. Every other value comes from the
SDK as an `EncodedValue`.

## Delivery outcomes

- `Ack`: done.
- `Redeliver{after}`: deliver the same message again. Zero is a handoff,
  which doesn't count as an attempt.
- `Retry{message}`: the delivery failed. The World retries it as its queue
  retries failures.

## What a binding implements

- **Host**:
  - the loop above;
  - mapping `WorldCall` to its World;
  - the queue consumer that turns deliveries into `DeliveryStart` and
    outcomes into acks.
- **SDK**:
  - workflow and step registration;
  - value conversion to and from devalue text;
  - the executor that applies jobs and sends commands;
  - the user-facing API.

## Open questions

- **Cancellation.** Steps receive an abort signal in the SDK, and go-workflow
  has cancel contexts backed by streams. Next to settle: how a step learns its
  run was cancelled mid-attempt, and whether the host polls for it.
- **Streams.** Workflow and step code write to run streams. Writes from step
  code can go straight to the World, but those from workflow code need
  ordering rules.
- **Child runs and `start` from workflows.** The SDK starts child runs inside
  a step. Next to settle: whether the core needs a command for them, or they
  stay an SDK-level step.
- **Batching across the boundary.** Activations batch jobs and effects batch
  calls, but commands are one call each. Measure the per-command cost over
  wasm, from JS and wazero, before deciding whether to batch them too.
- **Rollbacks.** go-workflow runs compensations registered by workflow code.
  The SDK has none today.
- **Telemetry.** Spans and step latency telemetry: which the core computes
  and which the host records.
- **`Result` encoding.** Results serialize as serde's `{"Ok": ...}` and
  `{"Err": ...}`. Decide whether to keep that or switch to tagged fields.
