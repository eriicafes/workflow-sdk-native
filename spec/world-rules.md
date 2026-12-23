# World rules

How a World decides its writes. Types are in
`crates/protocol/src/rules.rs`; the machine is `crates/core/src/rules/`.

A World stores runs and answers World calls. Which writes a call may make,
and what they change, are the same for every World: a step is created once,
a finished run takes no new entities, a hook's token has one owner, a lock
key admits at most its concurrency. The core decides them, as it decides
how a delivery executes, so Worlds of every language store the same runs
and refuse the same writes. A World only reads and writes its records.

The rules are those of the Workflow SDK's Local World,
`@workflow/world-local`, with its error codes, sentinels and messages: the
in-band fence, `run_created` with its start hook, the resilient start,
terminal-run guards, step ordering, hook tokens, forced claims and
retention, hook resume deduplication, waits, attributes, rate limits,
locks and their reclaim when a run ends, and zero retention, which deletes
a run's payloads when it ends.

## Parties

- **Rules**: a sans-IO state machine, one per World call it decides. It does
  no I/O and keeps no state between calls.
- **World**: reads the records the machine asks for and commits what it
  decides, atomically.

## The loop

```text
machine = Rules::start(RulesStart{call, now, limits, tag})
loop:
  match machine.next():
    Read{reads}     -> answers = [world.read(read) for read in reads]
                       machine.send(RulesAnswer{answers})
    Done{decision}  -> world.append(decision.events)
                       world.apply(decision.writes)
                       commit
                       answer the call with decision.result,
                       or with decision.error
```

- `call` is `events.create` or `events.createBatch`, with the World call's
  input. Other calls are the World's own.
- `now` is the World's clock; the machine has no other. `limits` holds
  `maxEvents`, the most events a run records (reported as a result's
  `maxEvents`), and `hookRetentionDays`, the longest a hook token's
  retention may reach past now. `tag` is the World's tag, or none.
- A `Read` names records by key. The World answers each, in order, with the
  record or with `none`. Its first `Read` asks for the records the call's
  events name: their run, and the step, wait, hook (with its disposal and
  resume) or token each is about. After that it asks for one record at a
  time and decides again from the start with every record it has, so it
  asks for a record at most once per call. A step, wait or hook event
  usually needs no read beyond the first.
- The machine reads its own writes: a batch's later events see the writes
  of the earlier ones.
- `Done` carries the events to append, the record writes, and what the call
  answers: `result`, or `error` instead. A refused call carries no events
  and no writes, unless the refusal is recorded: a start hook admission
  refused for a token another run holds records the refusal
  (`putStartHookRejection`), and a `lock_acquired` whose call still waits
  records the key's state (`putLockKey`, `putLockCall`). The World commits
  those and answers the error.

## Committing

A World commits a decision's events and writes together, or none of them,
and only while every record the machine read is unchanged:

- a World with transactions (SQLite, Postgres) reads and commits in one
  transaction, holding the database's write lock or the run's row lock;
- a World with conditional writes conditions each write on the records it
  read and on the run's event count, and when a condition fails it starts
  the call again with a new machine.

It appends the events first, then applies the writes in order. Each event
carries its event ID, `EventId::for_slot` of the next slot of its run's
log, from the event count the machine read. Appending an event raises its
run's event count to the event's slot: a decision may append to a run it
does not write, such as the `hook_disposed` a forced claim writes to the
hook's holder.

## Records

| Read | Key | Record |
| --- | --- | --- |
| `run` | `runId` | `run`: a `RunRecord`, the run with its `eventCount` (the highest slot of its log) and `seqInBand` (its in-band count), of a run the World serves |
| `runAnyTag` | `runId` | `run`, of a run stored under any tag, such as a token's owner |
| `lastSlot` | `runId` | `slot`: the highest slot of a run's log, for a run with no record |
| `step` | `runId`, `stepId` | `step`: a `Step` |
| `wait` | `runId`, `correlationId` | `wait`: a `Wait` |
| `hook` | `hookId` | `hook`: a live or retained `Hook` |
| `runHooks` | `runId` | `hooks`: the run's live and retained `Hook`s |
| `token` | `token` | `token`: a `TokenOwner`, the hook and run holding the token and its `retentionUntil` |
| `disposal` | `hookId` | `disposal`: a `HookDisposal`, the disposed hook's run and, for a forced claim, the hook that took its token |
| `resume` | `runId`, `resumeId` | `resume`: a `HookResume`, the hook, slot and `payloadDigest` of an accepted `hook_received` |
| `startHookRejection` | `runId` | `startHookRejection`: a `StartHookRejection`, the token and the run holding it |
| `eventAt` | `runId`, `slot` | `event` |
| `findEvent` | `runId`, `correlationId`, `eventType` | `event`: the first such event |
| `correlationAfter` | `runId`, `correlationId`, `after` | `slot`: the first slot after `after` holding an event of the correlation ID |
| `events` | `runId`, `after`, `before` | `events`: the events strictly between two slots, in order |
| `lockKey` | `key`, `tag` | `lockKey`: a `LockKeyState`, the key's open calls in order and its `lastToken` and `lastSeq` |
| `lockCall` | `runId`, `correlationId` | `lockCall`: a `LockCallRecord`, what the call asked for, its key's tag, and how it closed |
| `runLockCalls` | `runId` | `lockCalls`: the run's `LockCallRecord`s |
| `rateKey` | `key` | `rateKey`: a `RateKeyState`, the key's next free slot (`tatUs`) in the World's tag |

A tagged World serves untagged runs and its own (`run`); `runAnyTag` reads
past the tag. Lock keys are partitioned by tag: a call records its key's
tag, so a run's end reclaims it there. A World keeps rate limit keys under
its own tag (`''` untagged).

The events a World answers with carry their payloads: the machine returns
them, as an accepted resume's event, a run's `run_created` and the events a
writer skipped. Other records may leave payloads out (a run's input, output
and error, a step's input, output and error, a hook's metadata): the rules
don't read them. A World that leaves them out keeps the stored payloads
when a put's record has none, except after a purge.

## Writes

| Write | Fields | Does |
| --- | --- | --- |
| `putRun` | `record` | Writes a run's record, with its event count and in-band count. A new run takes the World's tag. |
| `putStep` | `step` | Writes a step. |
| `putWait` | `correlationId`, `wait` | Writes a wait. |
| `deleteRunWaits` | `runId` | Deletes a run's waits. |
| `putHook` | `hook` | Writes a hook. Its `resumeContext` is its run's, and need not be stored. |
| `deleteHook` | `hookId` | Deletes a hook. |
| `putToken` | `token`, `owner` | Gives a token to a hook. |
| `deleteToken` | `token` | Releases a token. |
| `putDisposal` | `hookId`, `disposal` | Records a hook's disposal, which is permanent. |
| `putResume` | `runId`, `resumeId`, `resume` | Records an accepted `hook_received`. |
| `putStartHookRejection` | `runId`, `rejection` | Records a refused start hook admission, which is permanent. |
| `putLockKey` | `key`, `tag`, `state` | Writes a lock key's state. A key's state is never deleted: its `lastToken` keeps fencing tokens increasing. |
| `putLockCall` | `call` | Writes a run's lock call. |
| `putRateKey` | `key`, `state` | Writes a rate limit key's next free slot. |
| `purgeRun` | `runId` | Deletes a run's payloads: its steps' input, output and error, its events' payload fields, its hooks' metadata, its stream chunks (each stream ends empty) and its snapshot. |
| `purgeStepWrite` | `runId`, `stepId`, `slot` | Deletes what a step that was running when its run's data was deleted wrote since: the step's output and error and the payload of the event at `slot`. |

A purge comes after the writes it follows. The call's result already
leaves out what `purgeStepWrite` deletes; `purgeRun` leaves the result's
event as it was written.

## Calls

- `events.create`: one event, `run_created` included, fenced when in band:
  an in-band write commits only while the run's `seqInBand` is its
  `expectedSeqInBand`, and one that appends counts one more.
- `events.createBatch`: the events in order, each decided against the
  writes of those before it, with its own outcome in `results`. An in-band
  batch is fenced once, and refused whole with `in_band_superseded` when
  the fence fails; each event then takes the in-band count after the slots
  of the events before it, and `allocated` is their sum. A refused event's
  writes are discarded, except a recorded refusal's.
  A refused event refuses every later event with its correlation ID
  (409 `batch-earlier-item-failed`), so an entity's outcome never commits
  behind its refused creation. In band, a refused outcome (`step_completed`,
  `step_failed`, `step_retrying`, `wait_completed` or `rate_acquired`)
  refuses every later event of the batch (409
  `batch-earlier-position-failed`), since a later event may have been
  decided from it: a World on the machine meets `batchOutcomeBarrier`.

## Over the C ABI and wasm

A rules machine is a session like a delivery's: `wfn_rules_new` creates
it, `wfn_rules_start` takes a `RulesStart`, `wfn_rules_send` takes a
`RulesAnswer`, and each writes the next `RulesNext` to the output
(`wfn_rules_output`, `wfn_rules_output_len`); `wfn_rules_free` frees it.
Messages are CBOR, as the worker protocol's are. Go drives it with
`(*core.Instance).StartRules` and `(*core.RulesSession).Send`, and
JavaScript with `Instance.startRules` and `RulesSession.send`.

## Worlds

The Rust SDK's Local World (`crates/sdk/src/worlds/local`) drives the
machine for `events.create` and `events.createBatch`: each call is one
SQLite `IMMEDIATE` transaction that answers the machine's reads from the
database and commits its decision. Vercel's World has no rules of its own:
its server decides.

## Conformance

The World vectors (`vectors/world/`, `vectors/world-local/`) play against
the machine with an in-memory record store
(`crates/core/tests/world_rules_vectors.rs`), so the rules pass every World
vector before a World stores anything. The store answers `runs.get`,
`events.list` and `events.get` itself. As with the Local World, the
`vectors/world/` vectors, whose reference is world-sim, play up to the calls
where world-local answers otherwise.
