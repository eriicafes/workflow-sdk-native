// Generates spec/vectors/world-local/*.json: World calls on rate limits and
// locks, and what the Workflow SDK's Local World answers them with. world-sim,
// the reference World of spec/vectors/world, keeps no rate limits or locks;
// `@workflow/world-local`'s storage does. It is driven through
// @eriicafes/workflow-native's World adapter (js/native/src/world.ts), as world.mjs drives
// world-sim, and its answers are written in the protocol's form, as the core
// reads them (protocol-form.mjs). world-local
// reads its clock from `Date`, so the generator replaces `Date` with one that
// reads the scenario's clock, as the SDK's own tests do with
// `vi.useFakeTimers({ toFake: ['Date'] })`. The vectors name their runs, and
// world-local numbers events by their log slot, so nothing else is random.
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SDK, VECTORS } from './paths.mjs';
import { asSent, inProtocolForm } from './protocol-form.mjs';

const clock = { now: 0 };
installClock();

const worldPkg = await import(`${SDK}/@workflow/world/dist/index.js`);
const { createStorage } = await import(`${SDK}/@workflow/world-local/dist/storage.js`);
const { databaseFor } = await import(`${SDK}/@workflow/world-local/dist/db/index.js`);
const { callWorld } = await import('../../../js/native/dist/world.mjs');

const OUT = `${VECTORS}/world-local`;
const VERSION = JSON.parse(readFileSync(`${SDK}/@workflow/world-local/package.json`, 'utf8')).version;
const SOURCE = `@workflow/world-local ${VERSION}`;
const LOCKS_TEST = `${SOURCE} src/storage/locks.test.ts > locks on the Local World`;
const RATES_TEST = `${SOURCE} src/storage/rate-limits.test.ts > rate limits on the Local World`;

// Runs named with ULIDs of T0, which world-local checks a run_created's ID
// against.
const RUNS = ['wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX', 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY', 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWZ'];
const [A, B, C] = RUNS;
const T0 = 1742984105076;
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const LOCKS = worldPkg.SPEC_VERSION_LOCKS;
const RATES = worldPkg.SPEC_VERSION_RATE_LIMITS;
const SINGLE = worldPkg.SPEC_VERSION_SINGLE_ORCHESTRATOR;
const bytes = (text) => new Uint8Array(Buffer.from(text, 'utf8'));
const LOCK_RUN = { deploymentId: 'dpl_lock', workflowName: 'lockWorkflow', input: bytes('devl[[]]') };
const RATE_RUN = { deploymentId: 'dpl_rate', workflowName: 'rateWorkflow', input: bytes('devl[[]]') };

const scenarios = [];
const scenario = (file, name, source, body) => scenarios.push({ file, name, source, body });
const lockScenario = (file, name, test, body) => scenario(file, name, `${LOCKS_TEST} > ${test}`, body);
const rateScenario = (file, name, test, body) => scenario(file, name, `${RATES_TEST} > ${test}`, body);

// ------------------------------------------------------------------ locks

lockScenario('lock-held', 'a lock call that holds a slot at once commits lock_acquired', 'commits lock_acquired in place of a call that holds a slot at once', async (w) => {
  await w.lockRun(A);
  await w.lockCreated(A, 'lock_1');
});

lockScenario('lock-handoff', 'a released slot is handed to the waiters in order, with fencing tokens', 'hands a released slot to the waiters in order, and returns the handoffs', async (w) => {
  for (const run of RUNS) await w.lockRun(run);
  const held = await w.lockCreated(A, 'lock_1');
  w.tick(10);
  const first = await w.lockCreated(B, 'lock_2');
  w.tick(10);
  const second = await w.lockCreated(C, 'lock_3');
  w.tick(10);
  await w.lockReleased(A, 'lock_1', tokenOf(held));
  w.tick(10);
  const claimed = await w.lockAcquired(B, first);
  w.tick(10);
  await w.lockReleased(B, 'lock_2', tokenOf(claimed));
  w.tick(10);
  await w.lockAcquired(C, second);
});

lockScenario('lock-waiting', 'a lock_acquired of a call that still waits is refused too early, committing nothing', 'refuses a lock_acquired with TooEarlyError while the call still waits', async (w) => {
  await w.lockRun(A);
  await w.lockCreated(A, 'lock_1');
  const waiting = await w.lockCreated(A, 'lock_2');
  w.tick(1000);
  await w.lockAcquired(A, waiting);
  await w.call('events.list', { runId: A });
});

lockScenario('lock-ticks-none', 'world-local runs no lock ticks: a waiting call names no tick and locks.tick is not served', 'runs no lock ticks: no capability, no World.locks, no lockTick on a wait', async (w) => {
  await w.lockRun(A);
  await w.lockCreated(A, 'lock_1');
  await w.lockCreated(A, 'lock_2');
  await w.call('locks.tick', { id: 'db', deploymentId: 'dpl_lock' });
});

lockScenario('lock-acquired-refused', 'a lock_acquired that names no lock_created of its call is refused', 'refuses a lock_acquired whose createdSlot is not its own lock_created', async (w) => {
  await w.lockRun(A);
  await w.lockCreated(A, 'lock_1');
  const waiting = await w.lockCreated(A, 'lock_2');
  const other = await w.lockCreated(A, 'lock_3');
  for (const createdSlot of [1, slotOf(other), 999]) await w.lockAcquired(A, waiting, { createdSlot });
  // A call the run never created.
  await w.create(A, 'lock_acquired', { createdSlot: slotOf(waiting) }, { correlationId: 'lock_unknown', specVersion: LOCKS });
  // Asked for with another key than it was created with.
  await w.lockAcquired(A, waiting, { createdSlot: slotOf(waiting), key: 'other' });
});

lockScenario('lock-acquired-twice', 'a second lock_acquired of a call is refused', 'refuses a lock_acquired for a call already acquired', async (w) => {
  await w.lockRun(A);
  await w.lockRun(B);
  const held = await w.lockCreated(A, 'lock_1');
  const waiting = await w.lockCreated(B, 'lock_2');
  await w.lockReleased(A, 'lock_1', tokenOf(held));
  await w.lockAcquired(B, waiting);
  await w.lockAcquired(B, waiting);
});

lockScenario('lock-release', 'a release names its fencing token; a retry converges and a wrong token is not held', 'releases by token, accepts a retried release, and refuses a wrong token', async (w) => {
  await w.lockRun(A);
  const held = await w.lockCreated(A, 'lock_1');
  await w.lockReleased(A, 'lock_1', tokenOf(held) + 1);
  w.tick(10);
  await w.lockReleased(A, 'lock_1', tokenOf(held));
  w.tick(10);
  await w.lockReleased(A, 'lock_1', tokenOf(held));
  await w.lockReleased(A, 'lock_unknown', 1);
  // The key is free again.
  await w.lockCreated(A, 'lock_2');
});

lockScenario('lock-lease-expired', 'a release after the lease ran out reports it', 'reports a release after the lease ran out', async (w) => {
  await w.lockRun(A);
  const held = await w.lockCreated(A, 'lock_1', { leaseTtlMs: MINUTE });
  w.tick(MINUTE);
  await w.lockReleased(A, 'lock_1', tokenOf(held));
});

lockScenario('lock-lease-expired-taken', 'a lease that ran out frees its slot for the next write, and the run\'s late release still learns it', 'answers a release long after another write expired the lease', async (w) => {
  await w.lockRun(A);
  await w.lockRun(B);
  const held = await w.lockCreated(A, 'lock_1', { leaseTtlMs: MINUTE });
  w.tick(MINUTE);
  await w.lockCreated(B, 'lock_2');
  w.tick(30 * DAY);
  await w.lockReleased(A, 'lock_1', tokenOf(held));
});

lockScenario('lock-concurrency', 'a key of concurrency 2 holds two calls, and a repeated lock_created takes no second slot', 'refuses a second lock_created for a call, taking no second slot', async (w) => {
  await w.lockRun(A);
  await w.lockRun(B);
  const first = await w.lockCreated(A, 'lock_DUP', { concurrency: 2 });
  await w.lockCreated(A, 'lock_DUP', { concurrency: 2 });
  // The key's second slot is still free; a third call waits.
  await w.lockCreated(A, 'lock_2', { concurrency: 2 });
  const waiting = await w.lockCreated(B, 'lock_3', { concurrency: 2 });
  await w.lockReleased(A, 'lock_DUP', tokenOf(first));
  await w.lockAcquired(B, waiting);
});

lockScenario('lock-keys', 'each key counts its own slots and tokens', 'keeps two keys independent', async (w) => {
  await w.lockRun(A);
  await w.lockCreated(A, 'lock_1');
  await w.lockCreated(A, 'lock_2', { key: 'cache' });
  await w.lockCreated(A, 'lock_3');
});

lockScenario('lock-run-ended', 'a run that ends gives back its calls, handing its slot to another run\'s waiter', 'reclaims a run that ends, handing its slot to a waiter of another run', async (w) => {
  await w.lockRun(A);
  await w.lockRun(B);
  await w.lockCreated(A, 'lock_1');
  // Run A also waits on another key behind B: its place is dropped too.
  await w.lockCreated(B, 'lock_2', { key: 'other' });
  const queuedOnOther = await w.lockCreated(A, 'lock_3', { key: 'other' });
  const waiting = await w.lockCreated(B, 'lock_4');
  w.tick(10);
  await w.create(A, 'run_completed', { output: bytes('devl[null]') }, { specVersion: LOCKS });
  await w.lockAcquired(B, waiting);
  // The ended run's late writes take nothing.
  await w.lockAcquired(A, queuedOnOther);
  await w.lockCreated(A, 'lock_5');
});

lockScenario('lock-run-cancelled', 'a run cancelled out of band gives back its calls', 'reclaims a run cancelled out of band', async (w) => {
  await w.lockRun(A);
  await w.lockRun(B);
  await w.lockCreated(A, 'lock_1');
  await w.lockCreated(B, 'lock_2');
  await w.create(A, 'run_cancelled', null, { inBand: false, specVersion: LOCKS });
});

lockScenario('lock-refused', 'lock events world-local may not decide are refused and take no slot', 'refuses lock events it may not decide', async (w) => {
  await w.lockRun(A, RATES);
  await w.lockCreated(A, 'lock_1');
  await w.lockRun(B);
  await w.lockCreated(B, 'lock_2', {}, { inBand: false });
  await w.create(B, 'lock_failed', { reason: 'waitlist_full' }, { correlationId: 'lock_x', specVersion: LOCKS });
  await w.lockCreated(B, 'lock_3', { key: '' });
  await w.lockCreated(B, 'lock_4', { concurrency: 0 });
  await w.lockCreated(B, 'lock_5', { leaseTtlMs: 1000 });
  await w.lockCreated(B, 'lock_6');
});

lockScenario('lock-reserved-key', 'a reserved $ key is refused unless the call opts in', 'refuses a reserved $ key unless the call opts in', async (w) => {
  await w.lockRun(A);
  await w.lockCreated(A, 'lock_1', { key: '$sdk.internal' });
  await w.lockCreated(A, 'lock_2', { key: '$sdk.internal', allowReservedKey: true });
  await w.lockCreated(A, 'lock_3', { key: 'a$b' });
});

// ------------------------------------------------------------ rate limits

rateScenario('rate-acquired', 'a rate limit call whose slot is now commits rate_acquired', 'commits rate_acquired in place of a call whose slot is now', async (w) => {
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_1');
});

rateScenario('rate-wait', 'a call that must wait commits rate_created, and its rate_acquired is accepted once, at its slot', 'accepts rate_acquired once, after acquireAt, for its own rate_created', async (w) => {
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_1');
  const waiting = await w.rateCreated(A, 'rate_2');
  w.tick(1000);
  await w.rateAcquired(A, waiting);
  await w.rateAcquired(A, waiting, { correlationId: 'rate_other' });
  await w.rateAcquired(A, waiting, { createdSlot: 1 });
  w.set(+dataOf(waiting).acquireAt);
  await w.rateAcquired(A, waiting);
  await w.rateAcquired(A, waiting);
});

rateScenario('rate-failed', 'a call whose slot is past its deadline commits rate_failed and reserves nothing', 'commits rate_failed past the deadline, and reserves nothing', async (w) => {
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_1');
  await w.rateCreated(A, 'rate_2', { expiresAt: w.now + 30_000 });
  await w.rateCreated(A, 'rate_3');
});

rateScenario('rate-deadline-cap', 'a far-future deadline is capped at 30 days', 'caps a far-future deadline at 30 days, and records the capped one', async (w) => {
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_1', { expiresAt: 8.64e15 });
});

rateScenario('rate-shared-key', 'a key is shared across runs, and keys are independent', 'shares a key across runs', async (w) => {
  await w.rateRun(A);
  await w.rateRun(B);
  await w.rateCreated(A, 'rate_1');
  await w.rateCreated(B, 'rate_2');
  await w.rateCreated(B, 'rate_3', { key: 'anthropic' });
});

rateScenario('rate-late-occurred-at', 'a call made early but granted late records its slot, not its occurredAt', 'records a call made early but granted late at its slot, not at its occurredAt', async (w) => {
  const call = { key: 'late', limit: 10, periodMs: 1000 };
  await w.rateRun(A);
  await w.rateRun(B);
  const first = await w.rateCreated(A, 'rate_1', call);
  const occurredAt = w.now + 1;
  w.set(+dataOf(first).acquireAt + worldPkg.rateLimitIntervalUs(call) / 1000);
  await w.rateCreated(B, 'rate_2', call, { occurredAt });
});

rateScenario('rate-burst', 'a burst is admitted at once on an idle key, then one per interval', 'admits a burst at once on an idle key, then one per interval', async (w) => {
  await w.rateRun(A);
  for (let i = 1; i <= 4; i++) await w.rateCreated(A, `rate_${i}`, { key: 'bursty', limit: 3, burst: 3 });
});

rateScenario('rate-burst-over-limit', 'a burst larger than the limit is admitted, and one past a day is refused', 'admits a burst larger than the limit, and refuses one past a day', async (w) => {
  await w.rateRun(A);
  for (let i = 1; i <= 6; i++) await w.rateCreated(A, `rate_${i}`, { key: 'saved', burst: 5 });
  await w.rateCreated(A, 'rate_7', { burst: 0 });
  await w.rateCreated(A, 'rate_8', { burst: 1 + 24 * 60 + 1 });
});

rateScenario('rate-late-wake', 'a call woken past its grace window is reserved again behind the calls since', 'reserves a call again when it wakes past its grace window', async (w) => {
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_1');
  const waiting = await w.rateCreated(A, 'rate_2');
  w.set(+dataOf(waiting).acquireAt + worldPkg.rateGraceMs(MINUTE) + 1);
  await w.rateCreated(A, 'rate_3');
  await w.rateAcquired(A, waiting);
  await w.rateAcquired(A, waiting);
});

rateScenario('rate-late-wake-burst', 'a call reserved again keeps its burst', 'keeps the burst when it reserves a late wake again', async (w) => {
  const call = { key: 'bursty-late', limit: 2, burst: 2 };
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_1', call);
  await w.rateCreated(A, 'rate_2', call);
  const waiting = await w.rateCreated(A, 'rate_3', call);
  w.set(+dataOf(waiting).acquireAt + worldPkg.rateGraceMs(MINUTE) + 1);
  await w.rateAcquired(A, waiting);
});

rateScenario('rate-late-wake-fail', 'a call late on every wake fails past its deadline', 'fails a late admission past the call deadline', async (w) => {
  const { waiting } = await lateTwice(w, w.now + 310_000);
  w.set(+dataOf(waiting).acquireAt + worldPkg.rateGraceMs(MINUTE, 2) + 1);
  await w.rateAcquired(A, waiting);
});

rateScenario('rate-late-wake-through', 'a call late on every wake goes ahead at its largest grace', 'lets a call late on every wake through at its largest grace', async (w) => {
  const { waiting } = await lateTwice(w, w.now + HOUR);
  w.set(+dataOf(waiting).acquireAt + worldPkg.rateGraceMs(MINUTE, 2) + 1);
  await w.rateAcquired(A, waiting);
});

rateScenario('rate-refused', 'rate events world-local may not decide are refused and reserve nothing', 'refuses rate events it may not decide', async (w) => {
  await w.rateRun(A, SINGLE);
  await w.rateCreated(A, 'rate_1');
  await w.rateRun(B);
  await w.rateCreated(B, 'rate_2', {}, { inBand: false });
  await w.create(B, 'rate_failed', { key: 'openai', limit: 1, periodMs: MINUTE, reason: 'max_wait' }, { correlationId: 'rate_x', specVersion: RATES });
  await w.rateCreated(B, 'rate_3', { key: '' });
  await w.rateCreated(B, 'rate_4');
});

rateScenario('rate-created-twice', 'a second rate_created of a call is refused and reserves nothing', 'refuses a second rate_created for a call, reserving nothing', async (w) => {
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_DUP');
  await w.rateCreated(A, 'rate_DUP');
  await w.rateCreated(A, 'rate_2');
});

rateScenario('rate-run-ended', 'a finished run reserves nothing', 'reserves nothing for a finished run', async (w) => {
  await w.rateRun(A);
  await w.create(A, 'run_completed', { output: bytes('devl[null]') }, { specVersion: RATES });
  await w.rateCreated(A, 'rate_1');
  await w.rateRun(B);
  await w.rateCreated(B, 'rate_2');
});

rateScenario('rate-run-cancelled', 'a late rate_acquired on a cancelled run is refused and reserves nothing', 'refuses a late rate_acquired on a cancelled run, reserving nothing', async (w) => {
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_1');
  const waiting = await w.rateCreated(A, 'rate_2');
  await w.create(A, 'run_cancelled', null, { inBand: false, specVersion: RATES });
  w.set(+dataOf(waiting).acquireAt + worldPkg.rateGraceMs(MINUTE) + 1);
  await w.rateAcquired(A, waiting);
  await w.rateRun(B);
  await w.rateCreated(B, 'rate_3');
});

rateScenario('rate-reserved-key', 'a reserved $ key is refused unless the call opts in', 'refuses a reserved $ key unless the call opts in', async (w) => {
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_1', { key: '$sdk.internal' });
  await w.rateCreated(A, 'rate_2', { key: '$sdk.internal', allowReservedKey: true });
});

rateScenario('rate-limit-changed', 'a new limit on a key applies after the slots reserved at the old one', 'one key used with different settings > a new limit applies after the slots already reserved at the old one', async (w) => {
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_1', { key: 'changed' });
  await w.rateCreated(A, 'rate_2', { key: 'changed' });
  await w.rateCreated(A, 'rate_3', { key: 'changed', limit: 60 });
  await w.rateCreated(A, 'rate_4', { key: 'changed', limit: 60 });
});

rateScenario('rate-mixed-burst', 'a bursting call goes ahead of calls waiting without one', 'one key used with different settings > a bursting call can go ahead of calls already waiting without one', async (w) => {
  const plain = { key: 'mixed', limit: 10, periodMs: 1000 };
  await w.rateRun(A);
  for (let i = 1; i <= 5; i++) await w.rateCreated(A, `rate_${i}`, plain);
  await w.rateCreated(A, 'rate_6', { ...plain, burst: 10 });
});

mkdirSync(OUT, { recursive: true });
for (const f of readdirSync(OUT)) unlinkSync(`${OUT}/${f}`);
for (const s of scenarios) {
  const script = inProtocolForm(await play(s.body));
  const vector = { name: s.name, source: s.source, kind: 'world', script };
  writeFileSync(`${OUT}/${s.file}.json`, JSON.stringify(vector, replacer, 2) + '\n');
}
console.log(`world-local: ${scenarios.length} vectors`);

// Plays a scenario against a fresh world-local in its own data directory,
// with the clock fixed for each call, recording each call, the time it was
// made at and the answer.
async function play(body) {
  const script = [];
  const dir = mkdtempSync(join(tmpdir(), 'wfn-world-local-'));
  const storage = createStorage(dir);
  const fences = new Map();
  const w = {
    now: T0,
    tick(ms) {
      w.now += ms;
    },
    set(ms) {
      w.now = ms;
    },
    async call(method, input) {
      const call = { method, input };
      clock.now = w.now;
      const result = await callWorld(storage, asSent(call));
      script.push({ now: w.now, call, result });
      return result;
    },
    // Appends an event; in-band, with the run's count, unless told otherwise.
    async create(runId, eventType, data, options = {}) {
      const { correlationId, occurredAt, specVersion, inBand = true, expectedSeqInBand, ...rest } = options;
      const event = { eventType, specVersion };
      if (data !== null) event.data = data;
      if (correlationId) event.correlationId = correlationId;
      if (occurredAt !== undefined) event.occurredAt = occurredAt;
      else if (inBand) event.occurredAt = w.now;
      const opts = { ...rest };
      if (inBand) {
        opts.inBand = true;
        opts.expectedSeqInBand = expectedSeqInBand ?? fences.get(runId) ?? worldPkg.IN_BAND_SEQ_AT_RUN_CREATION;
      }
      const result = await w.call('events.create', { runId, event, options: opts });
      if (result.ok && inBand) fences.set(runId, opts.expectedSeqInBand + (result.ok.event.allocated ?? 1));
      return result;
    },
    // Creates and starts a run, as the upstream tests' createRun does.
    async run(runId, data, specVersion) {
      await w.create(runId, 'run_created', data, { inBand: false, specVersion });
      await w.create(runId, 'run_started', null, { specVersion });
    },
    lockRun: (runId, specVersion = LOCKS) => w.run(runId, LOCK_RUN, specVersion),
    rateRun: (runId, specVersion = RATES) => w.run(runId, RATE_RUN, specVersion),
    // A lock_created, as the upstream test's lockCreated makes it; answers
    // the event committed in its place.
    async lockCreated(runId, correlationId, call = {}, options = {}) {
      const data = { key: 'db', concurrency: 1, leaseTtlMs: HOUR, creatorMessageId: 'msg_1', ...call };
      return committed(await w.create(runId, 'lock_created', data, { correlationId, specVersion: LOCKS, ...options }));
    },
    // The lock_acquired a waiting call writes once woken.
    async lockAcquired(runId, waiting, data = { createdSlot: slotOf(waiting) }) {
      return committed(await w.create(runId, 'lock_acquired', data, { correlationId: waiting.correlationId, specVersion: LOCKS }));
    },
    async lockReleased(runId, correlationId, fencingToken) {
      return committed(await w.create(runId, 'lock_released', { fencingToken }, { correlationId, specVersion: LOCKS }));
    },
    // A rate_created, as the upstream test's rateCreated makes it.
    async rateCreated(runId, correlationId, call = {}, options = {}) {
      const data = { key: 'openai', limit: 1, periodMs: MINUTE, expiresAt: w.now + 10 * MINUTE, creatorMessageId: 'msg_1', ...call };
      return committed(await w.create(runId, 'rate_created', data, { correlationId, specVersion: RATES, ...options }));
    },
    async rateAcquired(runId, waiting, { correlationId = waiting.correlationId, createdSlot = slotOf(waiting) } = {}) {
      return committed(await w.create(runId, 'rate_acquired', { createdSlot }, { correlationId, specVersion: RATES }));
    },
  };
  try {
    await body(w);
  } finally {
    databaseFor(dir).close();
    rmSync(dir, { recursive: true, force: true });
  }
  return script;
}

// Takes one call through two late wakes, each reserved again behind another
// call, as the upstream test's lateTwice does, and returns its third
// rate_created.
async function lateTwice(w, expiresAt) {
  await w.rateRun(A);
  await w.rateCreated(A, 'rate_1');
  let waiting = await w.rateCreated(A, 'rate_2', { expiresAt });
  for (const lateWakes of [1, 2]) {
    w.set(+dataOf(waiting).acquireAt + worldPkg.rateGraceMs(MINUTE, lateWakes - 1) + 1);
    await w.rateCreated(A, `rate_${lateWakes + 2}`);
    waiting = await w.rateAcquired(A, waiting);
  }
  return { waiting };
}

// The event a write committed, or undefined when it was refused.
function committed(result) {
  return result.ok?.event.event;
}

// An event's data, which the SDK's World answers as `eventData`.
function dataOf(event) {
  return event.eventData ?? event.data;
}

function slotOf(event) {
  return Number(event.eventId.slice('evnt_'.length));
}

function tokenOf(event) {
  return dataOf(event).fencingToken;
}

// Replaces `Date` with one whose clock is `clock.now`: `Date.now()` and
// `new Date()` read it, and every other use is the real `Date`'s.
function installClock() {
  const RealDate = globalThis.Date;
  class FixedDate extends RealDate {
    constructor(...args) {
      if (args.length === 0) super(clock.now);
      else super(...args);
    }
    static now() {
      return clock.now;
    }
  }
  globalThis.Date = FixedDate;
}

function replacer(key, value) {
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value && value.type === 'Buffer' && Array.isArray(value.data)) return Buffer.from(value.data).toString('base64');
  return value;
}
