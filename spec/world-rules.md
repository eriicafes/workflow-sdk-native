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
a run's payloads when it ends. The machine also decides a lock tick
(`locks.tick`), which world-local doesn't run, from the Workflow SDK's lock
rules (`@workflow/world`'s `locks.ts`), and a World's own limits on locks
and on the release of an ended run.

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

- `call` is `events.create`, `events.createBatch` or `locks.tick`, with
  the World call's input, or `runs.reclaim` (see "Releasing an ended
  run"). Other calls are the World's own.
- `now` is the World's clock; the machine has no other. `limits` holds
  `maxEvents`, the most events a run records (reported as a result's
  `maxEvents`), `hookRetentionDays`, the longest a hook token's retention
  may reach past now, and the optional limits under "Limits". `tag` is the
  World's tag, or none.
- A `Read` names records by key. The World answers each, in order, with the
  record or with `none`. Its first `Read` asks for the records the call's
  events name: their run, and the step, wait, hook (with its disposal and
  resume) or token each is about; a tick's first asks for the tick, and a
  reclaim's for the run, its lock calls and its hooks. After that it asks
  for one record at a time, or for several it knows it needs together,
  and decides again from the start with every record it has, so it asks
  for a record at most once per call. A step, wait or hook event usually
  needs no read beyond the first.
- The machine reads its own writes: a batch's later events see the writes
  of the earlier ones.
- `Done` carries the events to append, the record writes, and what the call
  answers: `result`, or `error` instead. It names in `reclaimPending` a
  run whose end left records to release, and carries in `lockHandoffs`
  the slots a `runs.reclaim` handed on. A refused call carries no events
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
| `lockTick` | `id` | `lockTick`: a `LockTickRecord`, the `key` and `tag` of the lock key a tick the World named serves |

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
- `locks.tick`: a lock key's housekeeping with no call, for a World that
  declares `lockTicks`. Below.
- `runs.reclaim`: the next part of an ended run's release. Below.

## Lock ticks

A World that runs lock ticks names, on a lock write's answer, the tick
that serves the key's queue for the writer's deployment (`lockTick`),
choosing its ID (`[A-Za-z0-9:_-]{1,256}`) and recording the key and tag
it serves; the machine doesn't name ticks. The runtime arms the tick and
later calls `locks.tick` with its ID and deployment. The machine decides
it as the World's half of the Workflow SDK's lock ticks
(`@workflow/world`'s `lock-ticks.ts`), on the lock rules of every other
lock write:

1. It refuses with a 400 an ID that isn't a tick ID, and one the World
   has no `lockTick` record of. The runtime drops a tick refused so.
2. It reads the key's state. While calls are queued on it, it reads the
   runs (`runAnyTag`) of the calls holding or handed a slot, in one
   round, and closes as `reclaimed` each whose run has ended or is gone.
3. It does the key's housekeeping, as every lock write does first:
   closes holders whose lease ran out, sends grants nobody claimed in
   time back to the end of the queue, and hands free slots to the
   queue's heads.
4. It writes the key's state when it changed, and how each closed call
   ended on its `lockCall`.
5. It answers a `lockTick` result: the slots it handed on
   (`lockHandoffs`), whose runs the runtime wakes, and, while calls of the
   tick's deployment still wait on the key (queued, or handed a slot they
   haven't claimed), the next tick: the same ID, at the first lease to run
   out or grant that may move on, and within the near-head backstop (65
   seconds) of now.

## Limits

`limits` may hold a World's own limits. Each is optional; without it the
machine decides as the Workflow SDK's Local World does.

- `maxLockWaiters`: the most calls that may wait on a lock key, 100,000
  (the SDK's `MAX_LOCK_WAITERS`) without it. A new call that would wait
  beyond it commits `lock_failed` with reason `waitlist_full` in place of
  its `lock_created`, as the SDK's `decideLockAcquire` decides with
  `maxWaiters`.
- `maxLockConcurrency`: the most concurrency a lock call may ask for;
  the SDK sets none. A `lock_created` asking for more commits, in band and
  in place of the call, `lock_failed` with reason `concurrency_too_high`
  and `maxConcurrency`, without touching the key or recording the call.
  It is checked where the SDK's World contract puts it: after the call's
  validation (a 400) and the fence and run checks, before the key is asked
  for a slot.
- `maxRunEndRecords`: the most record writes an ended run's release adds
  to one decision. Below.

## Releasing an ended run

A run that ends (`run_completed`, `run_failed`, `run_cancelled`) lets go
of what it holds: its waits are deleted (`deleteRunWaits`), its lock
calls are closed as `reclaimed`, handing the slots this frees to waiting
calls, and its hooks are deleted and their tokens released, except a hook
whose token is still retained, which stays until its retention ends.
Without `maxRunEndRecords` all of it is in the end's own decision.

With `maxRunEndRecords`, the release after the waits adds at most that
many record writes (`putLockKey`, `putLockCall`, `deleteHook`,
`deleteToken`) to the decision. It releases lock calls first, in
correlation ID order, then hooks, each whole or not at all, and stops at
the first that doesn't fit. A decision that leaves anything names the run
in `reclaimPending`. The World then calls `runs.reclaim` with the run, in
a decision of its own, after committing, and again while that decision
names the run; each releases the next part, and at least one lock call or
hook, so it ends even when one alone writes more than the limit.
`runs.reclaim` answers `done`; the slots it hands on are in the
decision's `lockHandoffs`, which the World wakes as it would a lock
write's handoffs, for instance by adding them to the answer of the call
that ended the run before it answers. It refuses with a 409
(`run-not-ended`) a run that hasn't ended, and does nothing for a run the
World doesn't hold. The waits and the run's purge (`purgeRun`) stay in the
end's decision, one write each.

`runs.reclaim` decides from its reads like any call: a lock call already
closed and a hook already deleted are not released again, so it is
idempotent, and two at once are safe, since the World commits each only
while the records it read are unchanged, and the one that loses decides
again. A World may call it for any ended run at any time, such as from a
sweep after a crash.

Between the end and its last reclaim, the run's remaining records stay,
and what is guaranteed is:

- No call waits forever on a slot of an ended run. A held slot is handed
  on when its lease runs out (at most a day), and a slot handed to a call
  of an ended run moves on when its grant's grace runs out, the call
  queueing again behind the others. A World that
  runs lock ticks does better: while calls wait on a key, each tick closes
  the calls of ended runs holding or handed a slot, and hands their slots
  on. Both read only the key's state and the runs of the slots in use.
- A hook token held by an ended run is taken by the next hook that asks
  for it, as for any token whose run ended and whose retention is over.
- A call of an ended run still queued on a key takes no slot from anyone
  ahead of it: it is closed when its run's release reaches it, or when a
  tick finds it handed a slot.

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
database and commits its decision. Like world-local, it runs no lock ticks
and sets none of the optional limits, so each run's end releases
everything in its own transaction. Vercel's World has no rules of its own:
its server decides.

## Conformance

The World vectors (`vectors/world/`, `vectors/world-local/`) play against
the machine with an in-memory record store
(`crates/core/tests/world_rules_vectors.rs`), so the rules pass every World
vector before a World stores anything. The store answers `runs.get`,
`events.list` and `events.get` itself. As with the Local World, the
`vectors/world/` vectors, whose reference is world-sim, play up to the calls
where world-local answers otherwise. No vector holds a lock tick or a
limit, since world-local has neither; `crates/core/tests/world_rules_locks.rs`
plays them with the same store.
