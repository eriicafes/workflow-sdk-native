// Generates spec/vectors/quickjs/*.json: runs of a corpus of workflows on the
// Workflow SDK's two engines, node:vm and QuickJS (`WORKFLOW_VM=quickjs`), on
// its Local World, and the event log each wrote. A run on QuickJS goes
// through the SDK's QuickJS orchestrator (`runWorkflowWithQuickJS`), so its
// log is what the core writes for a QuickJS run, and the logs' differences
// are where the QuickJS orchestrator's rules differ from node's.
//
// Each run is named with the same ULID on both engines. IDs, which the run's
// seed draws, are renamed in order of appearance, and the World's times and
// the measured latencies are left out, so the logs compare event for event.
// So are a step's latency `optimizations`: which of them a step records
// depends on whether the run's `run_started` or a batch's writes landed
// before the step started, which differs from one generation to the next.
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SDK, VECTORS } from './paths.mjs';

const OUT = `${VECTORS}/quickjs`;
const CORE = `${SDK}/@workflow/core/dist`;
const { workflowEntrypoint } = await import(`${CORE}/runtime.js`);
const { start } = await import(`${CORE}/runtime/start.js`);
const { setWorld } = await import(`${CORE}/runtime/world.js`);
const { getRun } = await import(`${CORE}/runtime/run.js`);
const { resumeHook } = await import(`${CORE}/runtime/resume-hook.js`);
const { createWorld } = await import(`${SDK}/@workflow/world-local/dist/index.js`);
const VERSION = JSON.parse(readFileSync(`${CORE}/../package.json`, 'utf8')).version;

process.env.WORKFLOW_DISABLE_COMPRESSION = '1';

// What `run.returnValue` compiles to in a workflow bundle: the SDK's own
// child-run completion module, its exports made locals.
const completion = readFileSync(`${CORE}/runtime/child-run-completion.js`, 'utf8').replace(/^export /gm, '');

const steps = {
  qjs_add: async (a, b) => a + b,
  qjs_id: async (v) => v,
  qjs_signal: async (signal) => signal.aborted,
  qjs_fail: async () => {
    throw new Error('step failed');
  },
  qjs_start: async (n) => (await start({ workflowId: 'child' }, [n])).runId,
  qjs_value: async (id) => getRun(id).returnValue,
  qjs_finished: async (ids) => {
    const out = [];
    for (const id of ids) if (['completed', 'failed', 'cancelled'].includes(await getRun(id).status)) out.push(id);
    return out;
  },
};
const registered = (globalThis[Symbol.for('@workflow/core//registeredSteps')] ??= new Map());
for (const [name, fn] of Object.entries(steps)) {
  fn.stepId = name;
  if (name === 'qjs_fail') fn.maxRetries = 0;
  registered.set(name, fn);
}

const workflows = {
  sequence: `async function sequence(n) {
    let sum = 0;
    for (let i = 0; i < n; i++) sum = await add(sum, i);
    return sum;
  }`,
  parallel: `async function parallel(n) {
    const outs = await Promise.all(Array.from({ length: n }, (_, i) => add(i, i)));
    return outs.reduce((a, b) => a + b, 0);
  }`,
  sleeps: `async function sleeps() {
    const a = await add(1, 2);
    await sleep(5);
    const b = await add(a, 3);
    await Promise.all([sleep(1), sleep(2)]);
    return b;
  }`,
  stepFails: `async function stepFails() {
    try {
      await fail();
    } catch (error) {
      return [error.name, error.message];
    }
  }`,
  random: `async function random() {
    const values = [Math.random(), Math.random()];
    const stamped = Date.now() > 0;
    return [await id(values), crypto.randomUUID().length, stamped];
  }`,
  hooks: `async function hooks() {
    const hook = createHook({ token: 'qjs-hook' });
    const seen = [];
    for await (const payload of hook) {
      seen.push(payload);
      if (seen.length === 2) break;
    }
    return seen;
  }`,
  hookDisposed: `async function hookDisposed() {
    const hook = createHook({ token: 'qjs-disposed' });
    await id(1);
    hook.dispose();
    return id(2);
  }`,
  hookOrSleep: `async function hookOrSleep() {
    const hook = createHook({ token: 'qjs-race' });
    const won = await Promise.race([hook.then(() => 'hook'), sleep(5).then(() => 'sleep')]);
    return won;
  }`,
  aborts: `async function aborts() {
    const controller = new AbortController();
    const before = await signal(controller.signal);
    controller.abort('stop');
    const after = await signal(controller.signal);
    return [before, after, controller.signal.aborted, controller.signal.reason];
  }`,
  attributes: `async function attributes() {
    await setAttributes({ stage: 'one' });
    await id(1);
    await setAttributes({ stage: 'two', other: 'x' });
    return 'ok';
  }`,
  locks: `async function locks() {
    const slot = await lock('qjs-key', { concurrency: 2 });
    const value = await id(slot.fencingToken > 0);
    const released = await slot.release();
    return [value, released.released];
  }`,
  rates: `async function rates() {
    await rateLimit({ key: 'qjs-rate', limit: 5, period: '1m' });
    return id('rated');
  }`,
  child: `async function child(n) {
    await createHook({ token: 'qjs-child' });
    return add(n, 1);
  }`,
  parent: `async function parent() {
    const runId = await startChild(41);
    return returnValue(runId);
  }`,
  throws: `async function throws() {
    await id(1);
    throw new Error('from the workflow');
  }`,
};

const code = `${completion}
const useStep = globalThis[Symbol.for("WORKFLOW_USE_STEP")];
const sleep = globalThis[Symbol.for("WORKFLOW_SLEEP")];
const createHook = globalThis[Symbol.for("WORKFLOW_CREATE_HOOK")];
const add = useStep("qjs_add");
const id = useStep("qjs_id");
const signal = useStep("qjs_signal");
const fail = useStep("qjs_fail");
const startChild = useStep("qjs_start");
const readValue = useStep("qjs_value");
const readFinished = useStep("qjs_finished");
const setAttributes = (attrs) => globalThis[Symbol.for("WORKFLOW_SET_ATTRIBUTES")](
  Object.entries(attrs).map(([key, value]) => ({ key, value })), {});
const lock = (key, options) => globalThis[Symbol.for("WORKFLOW_LOCK")](key, options);
const rateLimit = (options) => globalThis[Symbol.for("WORKFLOW_RATE_LIMIT")](options);
const returnValue = (id) => awaitChildRunCompletion(
  id, globalThis[Symbol.for("WORKFLOW_CONTEXT")].workflowRunId, () => readValue(id), (ids) => readFinished(ids));
if (!globalThis.__private_workflows) globalThis.__private_workflows = new Map();
${Object.entries(workflows)
  .map(([name, body]) => `globalThis.__private_workflows.set(${JSON.stringify(name)}, ${body});`)
  .join('\n')}`;

/** Data the World's clock, the host or a measurement decides. */
const DROPPED = new Set([
  'createdAt', 'occurredAt', 'startedAt', 'updatedAt', 'completedAt', 'retryAfter', 'resumeAt', 'expiresAt',
  'leaseExpiresAt', 'requestedAt', 'nodeVersion', 'deploymentId', 'traceCarrier', 'stack',
  'creatorMessageId', 'messageId', 'ownerMessageId', 'ttfs', 'stso', 'rsfs', 'finalSchedulingReplay',
  'optimizations',
]);

// The corpus: each workflow, its arguments, and what drives it from outside.
const corpus = [
  ['sequence', [4]],
  ['parallel', [5]],
  ['sleeps', []],
  ['stepFails', []],
  ['random', []],
  ['hooks', [], async (runId) => {
    await waitFor(async () => resumeHook('qjs-hook', { n: 1 }));
    await waitFor(async () => resumeHook('qjs-hook', { n: 2 }));
  }],
  ['hookDisposed', []],
  ['hookOrSleep', []],
  ['aborts', []],
  ['attributes', []],
  ['locks', []],
  ['rates', []],
  // The child ends once the parent waits on it.
  ['parent', [], async (runId, world) => {
    await waitFor(async () => {
      if (!(await readLog(world, runId, (s) => s)).some(([type]) => type === 'wait_created')) throw new Error('not waiting');
    });
    await waitFor(async () => resumeHook('qjs-child', {}));
  }],
  ['throws', []],
];

// Runs named with a ULID of now, which the World checks, the same on both
// engines.
const { monotonicFactory } = await import(`${SDK}/ulid/dist/node/index.js`).catch(() => import(`${SDK}/ulid/dist/index.esm.js`));
const nextUlid = monotonicFactory();

mkdirSync(OUT, { recursive: true });
for (const f of readdirSync(OUT)) unlinkSync(`${OUT}/${f}`);

for (const [workflow, args, drive] of corpus) {
  const ulid = nextUlid();
  const childUlid = nextUlid();
  const node = await runOn('node', [ulid, childUlid], workflow, args, drive);
  const quickjs = await runOn('quickjs', [ulid, childUlid], workflow, args, drive);
  const differences = diff(node.log, quickjs.log);
  if (JSON.stringify(node.outcome) !== JSON.stringify(quickjs.outcome)) differences.unshift({ outcome: { node: node.outcome, quickjs: quickjs.outcome } });
  writeFileSync(
    `${OUT}/${workflow}.json`,
    `${JSON.stringify({ source: `@workflow/core ${VERSION}`, workflow, args, node, quickjs, differences }, null, 1)}\n`,
  );
  console.log(`${workflow}: ${differences.length ? `${differences.length} differences` : 'same'}`);
}
process.exit(0);

/** Runs `workflow` on `vm` on a fresh Local World, returning its outcome and normalized log. */
async function runOn(vm, ulids, workflow, args, drive) {
  process.env.WORKFLOW_VM = vm;
  const dir = mkdtempSync(join(tmpdir(), 'qjs-vectors-'));
  // Messages go to the handler in process, never to the base URL.
  const world = createWorld({ dataDir: dir, recoverActiveRuns: false, baseUrl: 'http://localhost:3000' });
  // The run, then the child a parent starts.
  let n = 0;
  world.createRunId = () => ulids[n++];
  world.registerHandler('__wkf_workflow_', workflowEntrypoint(code));
  setWorld(world);
  await world.start?.();
  try {
    const run = await start({ workflowId: workflow }, args);
    const driving = drive?.(run.runId, world);
    let outcome;
    try {
      outcome = { value: await timeout(run.returnValue, 30_000) };
    } catch (error) {
      outcome = { error: { name: error?.cause?.name ?? error?.name, message: error?.message } };
    }
    await driving;
    const rename = renamer();
    const log = await readLog(world, run.runId, rename);
    return { outcome: renamed(outcome, rename), log };
  } finally {
    // Lets the delivery that wrote the run's end finish before the World closes.
    await new Promise((resolve) => setTimeout(resolve, 500));
    await world.close?.();
    rmSync(dir, { recursive: true, force: true, maxRetries: 10 });
    delete process.env.WORKFLOW_VM;
  }
}

/** The run's log, each event as its type, correlation ID and data, IDs renamed and times left out. */
async function readLog(world, runId, rename) {
  const events = [];
  let cursor;
  do {
    const page = await world.events.list({ runId, pagination: { sortOrder: 'asc', cursor }, resolveData: 'all' });
    events.push(...page.data);
    cursor = page.hasMore ? page.cursor : undefined;
  } while (cursor);
  const text = new TextDecoder();
  // A stack's frames are the engine's and the generator's paths.
  const unstacked = (s) => s.replace(/"(?:[^"\\]|\\.)*?(?:\\n)? {4}at (?:[^"\\]|\\.)*"/g, '"<stack>"');
  const show = (v) => {
    if (v instanceof Uint8Array) return rename(unstacked(text.decode(v)));
    if (v instanceof Date) return '<date>';
    if (Array.isArray(v)) return v.map(show);
    if (v && typeof v === 'object')
      return Object.fromEntries(
        Object.keys(v)
          .sort()
          .filter((k) => !DROPPED.has(k) && v[k] !== undefined)
          .map((k) => [k, show(v[k])]),
      );
    return typeof v === 'string' ? rename(v) : v;
  };
  return events.map((e) => [e.eventType, rename(e.correlationId ?? ''), show(e.eventData ?? {})]);
}

/**
 * Renames the IDs and UUIDs a run draws from its seed, and the random values
 * it draws, in order of appearance, which differ between runs of the
 * generator.
 */
function renamer() {
  const names = new Map();
  return (s) =>
    s.replace(/(?<![0-9A-Za-z])(?:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|(?:wrun|step|wait|hook|evnt|strm|rate|lock|attr|abrt)_[0-9A-Z]{26}|0\.\d{8,})(?![0-9A-Za-z])/g, (m) => {
      if (!names.has(m)) names.set(m, `<${names.size}>`);
      return names.get(m);
    });
}

/** `value` with its strings and numbers renamed. */
function renamed(value, rename) {
  if (typeof value === 'string') return rename(value);
  if (typeof value === 'number') {
    const name = rename(String(value));
    return name === String(value) ? value : name;
  }
  if (Array.isArray(value)) return value.map((v) => renamed(v, rename));
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, renamed(v, rename)]));
  return value;
}

/** The events where two logs differ, by index. */
function diff(a, b) {
  const out = [];
  for (let i = 0; i < Math.max(a.length, b.length); i++) {
    if (JSON.stringify(a[i]) !== JSON.stringify(b[i])) out.push({ index: i, node: a[i] ?? null, quickjs: b[i] ?? null });
  }
  return out;
}

async function waitFor(fn) {
  for (let i = 0; ; i++) {
    try {
      return await fn();
    } catch (error) {
      if (i > 400) throw error;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  }
}

function timeout(promise, ms) {
  let timer;
  return Promise.race([promise, new Promise((_, reject) => (timer = setTimeout(() => reject(new Error(`no result in ${ms}ms`)), ms)))]).finally(() => clearTimeout(timer));
}
