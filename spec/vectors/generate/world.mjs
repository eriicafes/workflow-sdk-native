// Generates spec/vectors/world/*.json: World calls and what the Workflow
// SDK's reference World answers them with. The World is `@workflow/world-sim`'s
// in-memory store (world-sim/store.ts, copied from vercel/workflow), driven
// through @eriicafes/workflow-native's World adapter (js/native/src/world.ts), and its answers
// are written in the protocol's form, as the core reads them
// (protocol-form.mjs).
import { writeFileSync, mkdirSync, readdirSync, unlinkSync, readFileSync } from 'node:fs';
import { SDK, VECTORS } from './paths.mjs';
import { asSent, inProtocolForm } from './protocol-form.mjs';
import { createSimStore } from './world-sim/store.ts';
import { callWorld } from '../../../js/native/dist/world.mjs';

const worldPkg = await import(`${SDK}/@workflow/world/dist/index.js`);
const OUT = `${VECTORS}/world`;
const PIN = JSON.parse(readFileSync(new URL('./world-sim/source.json', import.meta.url), 'utf8'));
const SOURCE = `@workflow/world-sim src/store.ts (vercel/workflow ${PIN.commit.slice(0, 7)})`;

const RUN = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX';
const OTHER_RUN = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY';
const T0 = 1742984105076;
const SPEC = worldPkg.SPEC_VERSION_SINGLE_ORCHESTRATOR;
const LEGACY_SPEC = worldPkg.SPEC_VERSION_SINGLE_ORCHESTRATOR - 1;
const bytes = (text) => new Uint8Array(Buffer.from(text, 'utf8'));
const RUN_DATA = { deploymentId: 'dpl_1', workflowName: 'order', input: bytes('devl[[1],100]') };

const scenarios = [];
const scenario = (file, name, section, body) => scenarios.push({ file, name, source: `${SOURCE} > ${section}`, body });

scenario('run-lifecycle', 'a run is created, started and completed', 'create: run_created, run_started, run_completed', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.call('runs.get', { runId: RUN });
  w.tick(5);
  await w.create(RUN, 'run_started', null);
  w.tick(5);
  await w.create(RUN, 'run_completed', { output: bytes('devl[7]') });
  await w.call('runs.get', { runId: RUN });
  await w.call('events.list', { runId: RUN });
});

scenario('run-created-twice', 'a second run_created of a run is refused', 'create: per-event-type validation, run_created', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
});

scenario('run-started-twice', 'run_started on a running run appends nothing', 'create: per-event-type validation, run_started', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'run_started', null, { inBand: false });
  await w.call('events.list', { runId: RUN });
});

scenario('run-started-creates-run', 'run_started with creation data creates a run whose run_created is missing', 'create: resilient start', async (w) => {
  await w.create(RUN, 'run_started', RUN_DATA, { inBand: false });
  await w.call('runs.get', { runId: RUN });
  await w.call('events.list', { runId: RUN });
});

scenario('run-not-found', 'calls on a run that does not exist', 'requireRun, runs.get', async (w) => {
  await w.call('runs.get', { runId: RUN });
  await w.create(RUN, 'run_started', null, { inBand: false });
  await w.create(RUN, 'run_failed', { error: bytes('devl[1]') }, { inBand: false });
  await w.create(RUN, 'attr_set', { writer: { type: 'workflow' }, changes: [{ key: 'region', value: 'eu' }] }, { inBand: false });
  await w.create(RUN, 'hook_created', { token: 'tok_1', isWebhook: false }, { correlationId: 'hook_1', inBand: false });
});

scenario('fence', 'in-band writes are fenced by the run\'s in-band count', 'fencedCreate', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'step_created', { stepName: 'charge', input: bytes('devl[[7]]') }, { correlationId: 'step_1' });
  // Out-of-band writes take a slot but leave the count.
  await w.create(RUN, 'step_started', { attempt: 1 }, { correlationId: 'step_1', inBand: false });
  await w.create(RUN, 'step_completed', { result: bytes('devl[8]') }, { correlationId: 'step_1', inBand: false });
  await w.call('events.list', { runId: RUN });
  // A stale count is refused and allocates nothing.
  await w.create(RUN, 'run_completed', { output: bytes('devl[8]') }, { expectedSeqInBand: 2 });
  await w.create(RUN, 'run_completed', { output: bytes('devl[8]') });
  await w.call('runs.get', { runId: RUN });
});

scenario('fence-occurred-at', 'an in-band write is stamped with its occurredAt', 'eventPosition, create', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  w.tick(100);
  await w.create(RUN, 'run_started', null, { occurredAt: T0 + 40 });
  await w.create(RUN, 'wait_created', { resumeAt: T0 + 60_000 }, { correlationId: 'wait_1', occurredAt: T0 + 50 });
  await w.call('events.list', { runId: RUN });
});

scenario('terminal-run', 'writes to a run that ended are refused', 'create: terminal-run guards', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'run_failed', { error: bytes('devl[1]'), errorCode: 'USER_ERROR' });
  await w.create(RUN, 'run_started', null, { inBand: false });
  await w.create(RUN, 'run_completed', { output: bytes('devl[1]') }, { inBand: false });
  await w.create(RUN, 'step_created', { stepName: 'charge', input: bytes('devl[[7]]') }, { correlationId: 'step_1', inBand: false });
  await w.create(RUN, 'wait_created', { resumeAt: T0 + 1000 }, { correlationId: 'wait_1', inBand: false });
  await w.create(RUN, 'attr_set', { writer: { type: 'workflow' }, changes: [{ key: 'region', value: 'eu' }] }, { inBand: false });
  await w.call('runs.get', { runId: RUN });
});

scenario('run-cancelled', 'a cancelled run accepts cancellation again and nothing else', 'create: terminal-run guards, run_cancelled', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  w.tick(10);
  await w.create(RUN, 'run_cancelled', null, { inBand: false });
  w.tick(10);
  await w.create(RUN, 'run_cancelled', null, { inBand: false });
  await w.create(RUN, 'run_completed', { output: bytes('devl[1]') });
  await w.call('runs.get', { runId: RUN });
});

scenario('step-lifecycle', 'a step is created, retried and completed', 'create: step ordering guards', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'step_created', { stepName: 'charge', input: bytes('devl[[7]]') }, { correlationId: 'step_1' });
  await w.create(RUN, 'step_created', { stepName: 'charge', input: bytes('devl[[7]]') }, { correlationId: 'step_1', inBand: false });
  w.tick(10);
  await w.create(RUN, 'step_started', { attempt: 1 }, { correlationId: 'step_1', inBand: false, stepCreatedAt: T0 });
  w.tick(10);
  await w.create(RUN, 'step_retrying', { error: bytes('devl[1]'), retryAfter: w.now + 5000 }, { correlationId: 'step_1', inBand: false });
  w.tick(1000);
  await w.create(RUN, 'step_started', { attempt: 2 }, { correlationId: 'step_1', inBand: false });
  w.tick(4000);
  await w.create(RUN, 'step_started', { attempt: 2 }, { correlationId: 'step_1', inBand: false });
  w.tick(10);
  await w.create(RUN, 'step_completed', { result: bytes('devl[8]') }, { correlationId: 'step_1', inBand: false });
  await w.create(RUN, 'step_failed', { error: bytes('devl[1]') }, { correlationId: 'step_1', inBand: false, afterStepBody: true });
  await w.create(RUN, 'step_started', { attempt: 1 }, { correlationId: 'step_2', inBand: false });
  await w.call('events.list', { runId: RUN });
});

scenario('step-lazy-start', 'a step_started with its input creates its step', 'create: lazy step creation', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'step_started', { attempt: 1, stepName: 'charge', input: bytes('devl[[7]]'), inline: true }, { correlationId: 'step_1' });
  await w.create(RUN, 'step_started', { attempt: 1, stepName: 'charge', input: bytes('devl[[7]]'), inline: true }, { correlationId: 'step_1' });
  await w.create(RUN, 'step_completed', { result: bytes('devl[8]') }, { correlationId: 'step_1' });
  await w.call('events.list', { runId: RUN });
});

scenario('step-lazy-start-legacy', 'before single orchestrators, a lazy step_started also records a step_created', 'create: lazy step creation', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false, specVersion: LEGACY_SPEC });
  await w.create(RUN, 'run_started', null, { inBand: false, specVersion: LEGACY_SPEC });
  await w.create(RUN, 'step_started', { attempt: 1, stepName: 'charge', input: bytes('devl[[7]]') }, { correlationId: 'step_1', inBand: false, specVersion: LEGACY_SPEC });
  await w.call('events.list', { runId: RUN });
});

scenario('step-after-run-ended', 'a step running when its run ended may still finish', 'create: step ordering guards, terminal run', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'step_created', { stepName: 'charge', input: bytes('devl[[7]]') }, { correlationId: 'step_1' });
  await w.create(RUN, 'step_created', { stepName: 'refund', input: bytes('devl[[7]]') }, { correlationId: 'step_2' });
  await w.create(RUN, 'step_started', { attempt: 1 }, { correlationId: 'step_1', inBand: false });
  await w.create(RUN, 'run_cancelled', null, { inBand: false });
  await w.create(RUN, 'step_completed', { result: bytes('devl[8]') }, { correlationId: 'step_1', inBand: false });
  await w.create(RUN, 'step_started', { attempt: 1 }, { correlationId: 'step_2', inBand: false });
});

scenario('hooks', 'a hook is created, receives and is disposed', 'create: hook existence guards, hook_created, hook_disposed', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'hook_created', { token: 'tok_1', metadata: bytes('devl[{}]'), isWebhook: true }, { correlationId: 'hook_1' });
  await w.create(RUN, 'hook_created', { token: 'tok_1', isWebhook: false }, { correlationId: 'hook_1', inBand: false });
  w.tick(10);
  await w.create(RUN, 'hook_received', { payload: bytes('devl[3]') }, { correlationId: 'hook_1', inBand: false, resumeId: 'res_1', resumePayloadDigest: 'ab'.repeat(32) });
  await w.create(RUN, 'hook_received', { payload: bytes('devl[3]') }, { correlationId: 'hook_2', inBand: false });
  await w.create(RUN, 'hook_disposed', null, { correlationId: 'hook_1' });
  await w.create(RUN, 'hook_received', { payload: bytes('devl[3]') }, { correlationId: 'hook_1', inBand: false });
  await w.create(RUN, 'hook_disposed', null, { correlationId: 'hook_1' });
  await w.call('events.list', { runId: RUN });
});

scenario('hook-conflict', 'a hook whose token another run holds records hook_conflict', 'create: per-event-type validation, hook_created', async (w) => {
  await w.create(OTHER_RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(OTHER_RUN, 'run_started', null);
  await w.create(OTHER_RUN, 'hook_created', { token: 'tok_1', isWebhook: false }, { correlationId: 'hook_1' });
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'hook_created', { token: 'tok_1', isWebhook: false }, { correlationId: 'hook_2' });
  await w.call('events.list', { runId: RUN });
  // A disposed hook frees its token.
  await w.create(OTHER_RUN, 'hook_disposed', null, { correlationId: 'hook_1' });
  await w.create(RUN, 'hook_created', { token: 'tok_1', isWebhook: false }, { correlationId: 'hook_3' });
});

scenario('waits', 'a wait is created and completed by its orchestrator', 'create: wait_created, wait_completed', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'wait_created', { resumeAt: T0 + 1000 }, { correlationId: 'wait_1' });
  await w.create(RUN, 'wait_created', { resumeAt: T0 + 1000 }, { correlationId: 'wait_1' });
  w.tick(1000);
  await w.create(RUN, 'wait_completed', null, { correlationId: 'wait_1', inBand: false });
  await w.create(RUN, 'wait_completed', null, { correlationId: 'wait_1' });
  await w.create(RUN, 'wait_completed', null, { correlationId: 'wait_1' });
  await w.create(RUN, 'wait_completed', null, { correlationId: 'wait_2' });
});

scenario('waits-legacy', 'before single orchestrators, any writer completes a wait', 'create: wait_completed', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false, specVersion: LEGACY_SPEC });
  await w.create(RUN, 'wait_created', { resumeAt: T0 + 1000 }, { correlationId: 'wait_1', inBand: false, specVersion: LEGACY_SPEC });
  await w.create(RUN, 'wait_completed', null, { correlationId: 'wait_1', inBand: false, specVersion: LEGACY_SPEC });
});

scenario('attributes', 'attr_set changes a run\'s attributes', 'applyEvent: attr_set', async (w) => {
  await w.create(RUN, 'run_created', { ...RUN_DATA, attributes: { tier: 'gold', region: 'us' } }, { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'attr_set', { writer: { type: 'workflow' }, changes: [{ key: 'region', value: 'eu' }, { key: 'tier', value: null }, { key: 'plan', value: 'pro' }] });
  await w.call('runs.get', { runId: RUN });
});

scenario('pagination', 'a log is read a page at a time', 'paginate, events.list, events.get', async (w) => {
  await w.create(RUN, 'run_created', RUN_DATA, { inBand: false });
  await w.create(RUN, 'run_started', null);
  for (let i = 1; i <= 3; i++) {
    w.tick(1);
    await w.create(RUN, 'wait_created', { resumeAt: T0 + 1000 * i }, { correlationId: `wait_${i}` });
  }
  const first = await w.call('events.list', { runId: RUN, pagination: { limit: 2 } });
  const second = await w.call('events.list', { runId: RUN, pagination: { limit: 2, cursor: first.ok.events.cursor } });
  await w.call('events.list', { runId: RUN, pagination: { limit: 2, cursor: second.ok.events.cursor } });
  await w.call('events.list', { runId: RUN, pagination: { limit: 5 } });
  await w.call('events.get', { runId: RUN, eventId: 'evnt_00000000000000000000000003' });
  await w.call('events.get', { runId: RUN, eventId: 'evnt_00000000000000000000000009' });
});

scenario('encryption-key', 'a World without keys answers runs.getEncryptionKey with no key', 'Storage', async (w) => {
  await w.call('runs.getEncryptionKey', { runId: RUN, deploymentId: 'dpl_1' });
});

scenario('unimplemented', 'calls the reference World does not serve', 'Storage', async (w) => {
  await w.call('locks.tick', { id: 'tick_1', deploymentId: 'dpl_1' });
});

mkdirSync(OUT, { recursive: true });
for (const f of readdirSync(OUT)) unlinkSync(`${OUT}/${f}`);
for (const s of scenarios) {
  const script = inProtocolForm(await play(s.body));
  const vector = { name: s.name, source: s.source, kind: 'world', script };
  writeFileSync(`${OUT}/${s.file}.json`, JSON.stringify(vector, replacer, 2) + '\n');
}
console.log(`world: ${scenarios.length} vectors`);

// Plays a scenario against a fresh store with a fixed clock, recording each
// call, the time it was made at and the answer.
async function play(body) {
  const script = [];
  const w = {
    now: T0,
    tick(ms) {
      w.now += ms;
    },
    async call(method, input) {
      const call = { method, input };
      const result = await callWorld(store, asSent(call));
      script.push({ now: w.now, call, result });
      return result;
    },
    // Appends an event; in-band, with the run's count, unless told otherwise.
    async create(runId, eventType, data, options = {}) {
      const { correlationId, occurredAt, specVersion = SPEC, inBand = true, expectedSeqInBand, ...rest } = options;
      const event = { eventType, specVersion };
      if (eventType !== 'noop') event.data = data;
      if (correlationId) event.correlationId = correlationId;
      if (occurredAt !== undefined) event.occurredAt = occurredAt;
      else if (inBand) event.occurredAt = w.now;
      const opts = { ...rest };
      if (inBand) {
        opts.inBand = true;
        opts.expectedSeqInBand = expectedSeqInBand ?? fences.get(runId) ?? worldPkg.IN_BAND_SEQ_AT_RUN_CREATION;
      }
      const input = { runId, event, options: opts };
      const result = await w.call('events.create', input);
      if (result.ok && inBand) fences.set(runId, opts.expectedSeqInBand + (result.ok.event.allocated ?? 1));
      return result;
    },
  };
  const fences = new Map();
  const store = createSimStore({
    now: () => w.now,
    ids: {
      runId() {
        throw new Error('the vectors name their runs');
      },
    },
  });
  await body(w);
  return script;
}

function replacer(key, value) {
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value && value.type === 'Buffer' && Array.isArray(value.data)) return Buffer.from(value.data).toString('base64');
  return value;
}
