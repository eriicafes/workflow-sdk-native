// Generates spec/vectors/world-client/*.json: the client calls (the
// protocol's `ClientCall`s) and what the Workflow SDK's reference World
// answers them with. The World is `@workflow/world-sim`'s in-memory store
// and streamer (world-sim/store.ts and world-sim/streams.ts, copied from
// vercel/workflow). World calls set the World up through @workflow/native's
// World adapter (js/world.mjs); client calls go to the store's own `runs`,
// `steps`, `events`, `hooks` and `streams` methods, converted to the
// protocol's form as the adapter converts its answers.
import { writeFileSync, mkdirSync, readdirSync, unlinkSync, readFileSync } from 'node:fs';
import { SDK, VECTORS } from './paths.mjs';
import { createSimStore } from './world-sim/store.ts';
import { createSimStreamer } from './world-sim/streams.ts';
import { callWorld, toProtocol, worldError } from '../../../js/world.mjs';

const worldPkg = await import(`${SDK}/@workflow/world/dist/index.js`);
const OUT = `${VECTORS}/world-client`;
const PIN = JSON.parse(readFileSync(new URL('./world-sim/source.json', import.meta.url), 'utf8'));
const SOURCE = `@workflow/world-sim src/store.ts, src/streams.ts (vercel/workflow ${PIN.commit.slice(0, 7)})`;

const RUN = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX';
const OTHER_RUN = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY';
const THIRD_RUN = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWZ';
const T0 = 1742984105076;
const SPEC = worldPkg.SPEC_VERSION_SINGLE_ORCHESTRATOR;
const bytes = (text) => new Uint8Array(Buffer.from(text, 'utf8'));
const runData = (workflowName) => ({ deploymentId: 'dpl_1', workflowName, input: bytes('devl[[1],100]') });

const scenarios = [];
const scenario = (file, name, section, body) => scenarios.push({ file, name, source: `${SOURCE} > ${section}`, body });

scenario('runs-list', 'runs are listed newest first, filtered and paged', 'runs.list, paginate', async (w) => {
  await w.create(RUN, 'run_created', runData('order'), { inBand: false });
  w.tick(10);
  await w.create(OTHER_RUN, 'run_created', runData('refund'), { inBand: false });
  await w.create(OTHER_RUN, 'run_started', null);
  await w.create(OTHER_RUN, 'run_completed', { output: bytes('devl[7]') });
  w.tick(10);
  await w.create(THIRD_RUN, 'run_created', runData('order'), { inBand: false });
  await w.client('runs.list', {});
  await w.client('runs.list', { workflowName: 'order' });
  await w.client('runs.list', { status: ['completed'] });
  await w.client('runs.list', { status: [] });
  await w.client('runs.list', { resolveData: 'none' });
  const first = await w.client('runs.list', { pagination: { limit: 2 } });
  await w.client('runs.list', { pagination: { limit: 2, cursor: first.ok.runs.cursor } });
  await w.client('runs.list', { pagination: { sortOrder: 'asc', limit: 1 } });
});

scenario('steps', 'a run\'s steps are read and listed', 'steps.get, steps.list', async (w) => {
  await w.create(RUN, 'run_created', runData('order'), { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'step_created', { stepName: 'charge', input: bytes('devl[[7]]') }, { correlationId: 'step_1' });
  w.tick(10);
  await w.create(RUN, 'step_created', { stepName: 'ship', input: bytes('devl[[8]]') }, { correlationId: 'step_2' });
  await w.create(RUN, 'step_started', { attempt: 1 }, { correlationId: 'step_1', inBand: false });
  await w.create(RUN, 'step_completed', { result: bytes('devl[9]') }, { correlationId: 'step_1', inBand: false });
  await w.client('steps.get', { runId: RUN, stepId: 'step_1' });
  await w.client('steps.get', { runId: RUN, stepId: 'step_1', resolveData: 'none' });
  await w.client('steps.get', { runId: RUN, stepId: 'step_9' });
  await w.client('steps.list', { runId: RUN });
  await w.client('steps.list', { runId: RUN, pagination: { sortOrder: 'asc', limit: 1 }, resolveData: 'none' });
  await w.client('steps.list', { runId: OTHER_RUN });
});

scenario('events', 'a run\'s events are listed, and one correlation ID\'s', 'events.list, events.listByCorrelationId', async (w) => {
  await w.create(RUN, 'run_created', runData('order'), { inBand: false });
  await w.create(RUN, 'run_started', null);
  w.tick(1);
  await w.create(RUN, 'step_created', { stepName: 'charge', input: bytes('devl[[7]]') }, { correlationId: 'step_1' });
  w.tick(1);
  await w.create(RUN, 'step_started', { attempt: 1 }, { correlationId: 'step_1', inBand: false });
  w.tick(1);
  await w.create(RUN, 'step_completed', { result: bytes('devl[8]') }, { correlationId: 'step_1', inBand: false });
  w.tick(1);
  await w.create(OTHER_RUN, 'run_created', runData('order'), { inBand: false });
  await w.create(OTHER_RUN, 'run_started', null);
  await w.create(OTHER_RUN, 'step_created', { stepName: 'charge', input: bytes('devl[[7]]') }, { correlationId: 'step_1' });
  await w.client('events.list', { runId: RUN });
  await w.client('events.list', { runId: RUN, resolveData: 'none' });
  const first = await w.client('events.list', { runId: RUN, pagination: { limit: 2, sortOrder: 'desc' } });
  await w.client('events.list', { runId: RUN, pagination: { limit: 2, sortOrder: 'desc', cursor: first.ok.events.cursor } });
  // world-sim matches a correlation ID across every run.
  await w.client('events.listByCorrelationId', { runId: RUN, correlationId: 'step_1' });
  await w.client('events.listByCorrelationId', { runId: RUN, correlationId: 'step_1', pagination: { limit: 1 }, resolveData: 'none' });
});

scenario('hooks', 'hooks are read and listed', 'hooks.get, hooks.list', async (w) => {
  await w.create(RUN, 'run_created', runData('order'), { inBand: false });
  await w.create(RUN, 'run_started', null);
  await w.create(RUN, 'hook_created', { token: 'tok_1', metadata: bytes('devl[{}]'), isWebhook: false }, { correlationId: 'hook_1' });
  w.tick(10);
  await w.create(RUN, 'hook_created', { token: 'tok_2', isWebhook: true }, { correlationId: 'hook_2' });
  await w.create(OTHER_RUN, 'run_created', runData('order'), { inBand: false });
  await w.create(OTHER_RUN, 'run_started', null);
  await w.create(OTHER_RUN, 'hook_created', { token: 'tok_3', isWebhook: false }, { correlationId: 'hook_3' });
  await w.client('hooks.get', { hookId: 'hook_1' });
  await w.client('hooks.get', { hookId: 'hook_9' });
  await w.client('hooks.list', { runId: RUN });
  await w.client('hooks.list', {});
  await w.client('hooks.list', { pagination: { sortOrder: 'asc', limit: 2 } });
});

scenario('streams', 'a stream is written, read a page at a time and closed', 'streams', async (w) => {
  await w.write(RUN, 'out', ['a', 'b', 'c']);
  await w.write(RUN, 'log', ['x']);
  await w.client('streams.list', { runId: RUN });
  await w.client('streams.getInfo', { runId: RUN, name: 'out' });
  const first = await w.client('streams.getChunks', { runId: RUN, name: 'out', limit: 2 });
  await w.client('streams.getChunks', { runId: RUN, name: 'out', limit: 2, cursor: first.ok.streamChunks.cursor });
  await w.client('streams.getChunks', { runId: RUN, name: 'out', startIndex: -1 });
  await w.client('streams.getChunks', { runId: RUN, name: 'out', startIndex: 1, limit: 1 });
  await w.client('streams.close', { runId: RUN, name: 'out' });
  await w.client('streams.getChunks', { runId: RUN, name: 'out' });
  await w.client('streams.getInfo', { runId: RUN, name: 'out' });
  // Reading a stream nobody wrote creates it.
  await w.client('streams.getInfo', { runId: RUN, name: 'empty' });
  await w.client('streams.list', { runId: RUN });
});

scenario('unimplemented', 'client calls the reference World has no methods for', 'Storage', async (w) => {
  await w.client('runs.setAttributes', { runId: RUN, changes: [{ key: 'region', value: 'eu' }] });
  await w.client('runs.deleteDataMany', { runIds: [RUN] });
  await w.client('analytics.runs.get', { runId: RUN });
});

mkdirSync(OUT, { recursive: true });
for (const f of readdirSync(OUT)) unlinkSync(`${OUT}/${f}`);
for (const s of scenarios) {
  const script = await play(s.body);
  const vector = { name: s.name, source: s.source, kind: 'world-client', script };
  writeFileSync(`${OUT}/${s.file}.json`, JSON.stringify(vector, replacer, 2) + '\n');
}
console.log(`world-client: ${scenarios.length} vectors`);

// Plays a scenario against a fresh store and streamer with a fixed clock,
// recording each call, the time it was made at and the answer.
async function play(body) {
  const script = [];
  const w = {
    now: T0,
    tick(ms) {
      w.now += ms;
    },
    async call(method, input) {
      const call = { method, input };
      const result = await callWorld(store, structuredClone(call));
      script.push({ now: w.now, call, result });
      return result;
    },
    async client(method, input) {
      const client = { method, input };
      let result;
      try {
        result = { ok: await answer(store, streamer, structuredClone(client)) };
      } catch (error) {
        result = { err: worldError(error) };
      }
      script.push({ now: w.now, client, result });
      return result;
    },
    // Appends chunks to a stream, as the World call `streams.writeMulti`.
    async write(runId, name, chunks) {
      const call = { method: 'streams.writeMulti', input: { runId, name, chunks: chunks.map(bytes) } };
      await streamer.streams.writeMulti(runId, name, call.input.chunks);
      script.push({ now: w.now, call, result: { ok: 'done' } });
    },
    // Appends an event; in-band, with the run's count, unless told otherwise.
    async create(runId, eventType, data, options = {}) {
      const { correlationId, occurredAt, specVersion = SPEC, inBand = true, inBandCount, ...rest } = options;
      const event = { eventType, specVersion };
      if (eventType !== 'noop') event.data = data;
      if (correlationId) event.correlationId = correlationId;
      if (occurredAt !== undefined) event.occurredAt = occurredAt;
      else if (inBand) event.occurredAt = w.now;
      const opts = { ...rest };
      if (inBand) opts.inBandCount = inBandCount ?? fences.get(runId) ?? worldPkg.IN_BAND_SEQ_AT_RUN_CREATION;
      const input = { runId, event, options: opts };
      const result = await w.call('events.create', input);
      if (result.ok) fences.set(runId, result.ok.event.inBandCount);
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
  const streamer = createSimStreamer();
  await body(w);
  return script;
}

// Answers a client call with the store's and the streamer's methods, in the
// protocol's `ClientResult` form.
async function answer(store, streamer, { method, input }) {
  const page = (value, name) => toProtocol(value, `${name}List`);
  switch (method) {
    case 'runs.list': {
      const result = await store.runs.list(input);
      const data = [];
      for (const run of result.data) data.push({ ...run, inBandCount: await inBandCount(store, run.runId) });
      return { runs: page({ ...result, data }, 'Run') };
    }
    case 'steps.get': {
      const step = await store.steps.get(input.runId, input.stepId, { resolveData: input.resolveData });
      return { step: toProtocol(step, 'Step') };
    }
    case 'steps.list':
      return { steps: page(await store.steps.list(input), 'Step') };
    case 'events.list': {
      const result = await store.events.list(input);
      const full = await store.events.list({ ...input, resolveData: 'all' });
      const events = page(withData(result, full), 'Event');
      events.snapshot = { eventCount: result.snapshot.seq, inBandCount: result.snapshot.seqInBand };
      return { events };
    }
    case 'events.listByCorrelationId': {
      const result = await store.events.listByCorrelationId(input);
      const full = await store.events.listByCorrelationId({ ...input, resolveData: 'all' });
      return { correlatedEvents: page(withData(result, full), 'Event') };
    }
    case 'hooks.get':
      return { hook: toProtocol(await store.hooks.get(input.hookId, { resolveData: input.resolveData }), 'Hook') };
    case 'hooks.list':
      return { hooks: page(await store.hooks.list(input), 'Hook') };
    case 'streams.close':
      await streamer.streams.close(input.runId, input.name);
      return 'done';
    case 'streams.getChunks': {
      // The SDK's getChunks reads from a cursor only; a `startIndex` without
      // one reads from that chunk, counting back from the end when negative.
      let cursor = input.cursor;
      if (cursor === undefined && input.startIndex) {
        const { tailIndex } = await streamer.streams.getInfo(input.runId, input.name);
        cursor = String(input.startIndex < 0 ? Math.max(0, tailIndex + 1 + input.startIndex) : input.startIndex);
      }
      const chunks = await streamer.streams.getChunks(input.runId, input.name, { limit: input.limit, cursor });
      return { streamChunks: toProtocol(chunks, 'StreamChunksPage') };
    }
    case 'streams.getInfo':
      return { streamInfo: await streamer.streams.getInfo(input.runId, input.name) };
    case 'streams.list':
      return { streamNames: await streamer.streams.list(input.runId) };
    default:
      throw Object.assign(new Error(`${method} is not implemented`), { worldCode: 'unimplemented' });
  }
}

// A page of events read without their payloads keeps the data of each
// event that has data, as the protocol's events carry it, where the SDK
// leaves out data it stripped bare. `full` is the same page read whole.
function withData(page, full) {
  const hasData = new Set(full.data.filter((event) => 'eventData' in event).map((event) => event.eventId));
  const data = page.data.map((event) =>
    'eventData' in event || !hasData.has(event.eventId) ? event : { ...event, eventData: {} }
  );
  return { ...page, data };
}

// The run's in-band count, from the snapshot of a one-event read, as
// js/world.mjs reads it for `runs.get`.
async function inBandCount(store, runId) {
  const page = await store.events.list({ runId, pagination: { sortOrder: 'asc', limit: 1 }, resolveData: 'none' });
  return page.snapshot?.seqInBand ?? 0;
}

function replacer(key, value) {
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value && value.type === 'Buffer' && Array.isArray(value.data)) return Buffer.from(value.data).toString('base64');
  return value;
}
