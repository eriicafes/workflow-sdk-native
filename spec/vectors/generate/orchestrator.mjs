// Generates spec/vectors/delivery/orchestrator-*.json: scripted orchestrator deliveries.
// Step IDs and random values come from the SDK's own generators (seedrandom
// and ulid's monotonicFactory, seeded as the SDK seeds a run), and the errors
// the core writes from the SDK's serializer and error classes.
import { onHost } from './host.mjs';
import { writeFileSync, mkdirSync, readdirSync, unlinkSync } from 'node:fs';
import { SDK, VECTORS, require } from './paths.mjs';
const OUT = `${VECTORS}/delivery`;
const seedrandom = require('seedrandom');
const { monotonicFactory } = await import(`${SDK}/ulid/dist/node/index.js`).catch(() => import(`${SDK}/ulid/dist/index.esm.js`));
const ser = await import(`${SDK}/@workflow/core/dist/serialization.js`);
const errs = await import(`${SDK}/@workflow/errors/dist/index.js`);
const worldPkg = await import(`${SDK}/@workflow/world/dist/index.js`);
const { runIdCreatedAt } = await import(`${SDK}/@workflow/core/dist/runtime/run-id-time.js`);
// A replay divergence's message, as the SDK's ReplayDivergenceError carries it.
const divergenceMessage = (reason, eventId) => new errs.ReplayDivergenceError(reason, { eventId }).message;
// The recovery replays a delivery makes before it declares the log corrupted.
const MAX_RECOVERY_REPLAYS = (await import(`${SDK}/@workflow/core/dist/runtime/constants.js`)).getReplayDivergenceMaxRetries();
const { stepDispatchIdempotencyKey } = await import(`${SDK}/@workflow/core/dist/runtime/helpers.js`);
const { computeStepLatencyTracking, computeStepLatencyEventData } = await import(`${SDK}/@workflow/core/dist/runtime/step-latency.js`);
const { reportedDivergenceEventIds } = await import(`${SDK}/@workflow/core/dist/runtime/replay-recovery-reporter.js`);
const { isTurboFirstDeliveryAgeAdmitted } = await import(`${SDK}/@workflow/core/dist/runtime/constants.js`);
const constants = await import(`${SDK}/@workflow/core/dist/runtime/constants.js`);
const { formatErrorCauseChain } = await import(`${SDK}/@workflow/core/dist/types.js`);
const { classifyRunError } = await import(`${SDK}/@workflow/core/dist/classify-error.js`);
const { describeError } = await import(`${SDK}/@workflow/core/dist/describe-error.js`);
const { START_REFUSED_WARNING } = await import(`${SDK}/@workflow/core/dist/runtime/spec9/step-executor.js`);
const waitTimer = await import(`${SDK}/@workflow/core/dist/runtime/spec9/wait-timer.js`);

mkdirSync(OUT, { recursive: true });
for (const f of readdirSync(OUT)) if (f.startsWith('orchestrator-')) unlinkSync(`${OUT}/${f}`);

const b64 = (s) => Buffer.from(typeof s === 'string' ? Buffer.from(s, 'utf8') : s).toString('base64');
// A devalue value as the core and the SDK exchange it: `devl` and the text.
const val = (s) => b64('devl' + s);
// V8's stack without frames, as the core writes it, through the cause chain.
const noStack = (e) => { if (typeof e?.stack === 'string') Object.defineProperty(e, 'stack', { value: e.stack.split('\n').filter((l) => !l.startsWith('    at ')).join('\n'), writable: true, configurable: true, enumerable: false }); if (e?.cause instanceof Error) noStack(e.cause); return e; };
const runError = async (e) => b64(await ser.dehydrateRunError(noStack(e), RUN_ID, undefined, globalThis, true));
const stepErrorText = async (e) => Buffer.from(await ser.dehydrateStepError(noStack(e), RUN_ID, undefined, [], globalThis, true)).subarray(4).toString();
// What the SDK's `failRun` logs before it fails the run with `error`.
const failedLog = (error, errorCode) => ({
  level: 'error',
  message: 'Error while running workflow',
  attributes: { workflowRunId: RUN_ID, errorCode, errorName: error.name, errorMessage: error.message, errorStack: noStack(error).stack, errorCause: formatErrorCauseChain(error) || undefined },
});

const RUN_ID = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX';
const WORKFLOW = 'order';
const STEP = 'charge';
const T0 = 1742984105076;
const CLOCK = runIdCreatedAt(RUN_ID);
const NOW = T0 + 10_000;
const INPUT = '[[1],100]';
const STEP_INPUT = '[[7]]';
const MSG = 'msg_1';
const DAY = 86_400_000;

// The SDK's generator for a run: Math.random and correlation ULIDs.
const generator = () => {
  const rng = seedrandom(`${RUN_ID}:${WORKFLOW}:`);
  const ulid = monotonicFactory(() => rng());
  return { stepId: () => `step_${ulid(CLOCK)}`, random: (n) => Array.from({ length: n }, () => rng()) };
};
const ids = (() => { const g = generator(); return Array.from({ length: 4 }, () => g.stepId()); })();

// The run as the World answers with it. The spec version of the last one
// built is the one the workflow's run info carries.
let runSpec = 9;
const run = (fields = {}) => {
  const answer = { runId: RUN_ID, workflowName: WORKFLOW, status: 'running', specVersion: 9, createdAt: T0, updatedAt: T0, ...fields };
  runSpec = answer.specVersion;
  return answer;
};
let eventSeq = 0;
const event = (eventType, data, createdAt, correlationId) => ({
  runId: RUN_ID, eventId: `evnt_01JQ8Z5K3M00000000000000${String(++eventSeq).padStart(2, '0')}`,
  eventType, ...(data === undefined ? {} : { data }), ...(correlationId ? { correlationId } : {}), createdAt, specVersion: 9,
});
const runCreated = () => event('run_created', { workflowName: WORKFLOW, input: b64('devl' + INPUT) }, T0);
const runStarted = () => event('run_started', undefined, T0 + 50);
const stepCreatedData = (name = STEP, own = false) => ({ stepName: name, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT), ...(own ? { creatorMessageId: MSG } : {}) });
// The latest step_created of each step, which its message names.
const createdEvents = {};
const stepCreated = (id, at = T0 + 60, name = STEP, own = false) => (createdEvents[id] = event('step_created', stepCreatedData(name, own), at, id));
const stepStarted = (id, at) => event('step_started', { stepName: STEP, attempt: 1 }, at, id);
const stepCompleted = (id, result, at) => event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl' + result) }, at, id);
const stepFailed = (id, error, at) => event('step_failed', { stepName: STEP, workflowName: WORKFLOW, attempt: 1, error: b64('devl' + error) }, at, id);

// The workflow's queue, and the lock tick queue, under no queue namespace.
const QUEUE = `__wkf_workflow_${WORKFLOW}`;
const LOCK_TICK_QUEUE = '__wkf_workflow_$lock-ticks';
// The delivery, as the queue describes it.
const meta = (fields = {}) => ({ queueName: QUEUE, messageId: MSG, attempt: 1, deliveryCount: 1, createdAt: T0, ...fields });
const deliveryStart = (fields = {}) => ({
  protocolVersion: 0,
  message: { runId: RUN_ID, ...fields.message },
  meta: meta(fields.meta),
  now: NOW,
  entropy: b64(Buffer.alloc(32, 7)),
  registry: { workflows: [WORKFLOW], steps: [{ name: STEP, maxRetries: 2 }] },
  // Steps are queued unless a vector runs them inline.
  limits: { maxInlineSteps: 0 },
  ...Object.fromEntries(Object.entries(fields).filter(([k]) => !['message', 'meta', 'methods', 'maxQueueDelayMs'].includes(k))),
  // The World fences in-band writes and takes batches unless a vector says.
  capabilities: { inBandFence: true, ...fields.capabilities },
  ...withMethods(fields.methods ?? ['events.createBatch']),
  ...(fields.maxQueueDelayMs !== undefined ? { maxQueueDelayMs: fields.maxQueueDelayMs } : {}),
});
const withMethods = (methods) => (methods.length > 0 ? { methods } : {});
// The methods of a World that pushes a run's events.
const PUSHED = ['events.createBatch', 'events.subscribe'];
// A run message queued with `queue.queue`, delayed until `at` when it is
// later than `now`.
const queueCall = (message, opts = {}, queueName = QUEUE) => ({ method: 'queue.queue', input: { queueName, message, ...(Object.keys(opts).length ? { opts } : {}) } });
const delayUntil = (at, now = NOW) => (at > now ? { delaySeconds: (at - now) / 1000 } : {});

// The poll intervals of the session's feed of the run's log when the limits
// leave them unset, as the SDK's ORCHESTRATOR_POLL_INTERVAL_MS and
// ORCHESTRATOR_FEED_POLL_INTERVAL_MS.
const POLL_INTERVAL = 2_000;
const FEED_POLL_INTERVAL = 10_000;
// How many outcomes a delivery runs ahead of when the limits leave it unset.
const { getRunAheadDepth: defaultRunAheadDepth } = await import(`${SDK}/@workflow/core/dist/runtime/constants.js`);
const RUN_AHEAD_DEPTH = defaultRunAheadDepth();
// How long a page of the poll may take when the limits leave it unset, as
// the SDK's DEFAULT_ORCHESTRATOR_READ_TIMEOUT_MS.
const { DEFAULT_ORCHESTRATOR_READ_TIMEOUT_MS: READ_TIMEOUT } = await import(`${SDK}/@workflow/core/dist/runtime/spec9/read-deadline.js`);

// A delivery's script: the turn the session starts with, then each feed and
// the turn it returns, with the commands workflow code sends between them.
// The session's own timers and its feed of the run's log are modelled here:
// it starts the feed when the orchestrator first waits on steps, or on any
// wait when the World pushes the run's events (`events.subscribe`), and arms
// a timer for each wait that is not over.
class Vector {
  constructor(file, name, start) {
    this.file = file; this.name = name; this.start = start; this.id = 0; this.now = start.now;
    this.turn = { actions: [] };
    this.script = [{ turn: this.turn }];
    this.push = (start.methods ?? []).includes('events.subscribe');
    this.watching = false;
    this.wake = undefined;
    this.knownSlot = 0;
    this.sent = new Map();
    this.runEnded = [];
    // The run's events the answers named, by ID, and what the process
    // remembers of the run (`runtime/spec9/consumed-position.js`).
    this.events = new Map();
    this.consumed = start.memory?.consumed;
    this.completedWaits = [...(start.memory?.completedWaits ?? [])];
    // The boundaries that ran steps inline, as `recordRunAheadSpan` counts
    // them by what they observed.
    this.boundaries = undefined;
    // The passes over the log, the first and those after each new event.
    this.passCount = 0;
    this.taken = new Set();
    // The steps the delivery started ahead of their own start's write, whose
    // outcomes the workflow takes ahead of theirs.
    this.ahead = new Set();
    // Those among them whose code started before their start's write went
    // out, with when it did.
    this.early = new Map();
    // What the delivery's span gains.
    this.attributes = {};
    // What the delivery logs, in order; a first message too old for the
    // turbo path logs so first.
    this.logs = [];
    const age = this.turboSkippedAge();
    const requestId = this.start.meta.requestId;
    if (age !== undefined) this.info('First orchestrator message is older than a first delivery can be; loading the log instead of taking the turbo path', { workflowRunId: RUN_ID, messageAgeMs: age, ...(requestId ? { requestId } : {}) });
  }
  // A record the delivery logs, as the SDK's runtime logger logs it.
  log(...records) { this.logs.push(...records); return this; }
  // Records of what the delivery warned of before its last replay began.
  warned(...records) { this.logs.splice(this.logs.findLastIndex((record) => record.message === 'Starting workflow execution'), 0, ...records); return this; }
  // A record the host logs at once, with those before it, as a delivery that
  // restarts after an earlier start of its run logs it.
  live(message, attributes) {
    this.info(message, attributes);
    this.turn.actions.push({ type: 'log', records: this.logs });
    this.logs = [];
    return this;
  }
  // The in-delivery wait for a rate limit slot the SDK logs as it begins, and
  // as it ends early.
  slotWait(waitMs) { return this.rateLog('Waiting in process for a rate limit slot', { waitMs }); }
  slotWaitEnded(waitedMs) { return this.rateLog('In-process rate limit wait ended early', { waitedMs }); }
  rateLog(message, attributes) {
    this.log({ level: 'debug', message, attributes: { workflowRunId: RUN_ID, ...attributes } });
    this.turn.actions.push({ type: 'log', records: this.logs });
    this.logs = [];
    return this;
  }
  // The warning the SDK's `recordDivergence` logs through the run's logger
  // as a replay that diverged replays again from a fresh load, its fields as
  // it builds them (`logFields`, undefined ones dropped). On node:vm its
  // `loopIteration` counts the orchestrator loop's passes, each of which
  // replays. `log` is the log the replay held.
  diverged({ eventId, log, message, prior = [] }) {
    const divergenceEventIds = [...prior, eventId].slice(-(MAX_RECOVERY_REPLAYS + 1));
    return this.log({
      level: 'warn',
      message: 'Workflow replay diverged; replaying again from a fresh load before declaring the event log corrupted',
      attributes: {
        workflowRunId: RUN_ID,
        workflowName: WORKFLOW,
        errorCode: 'REPLAY_DIVERGENCE',
        divergenceEventId: eventId,
        ...(prior.length > 0 ? { priorDivergenceEventId: prior.at(-1) } : {}),
        divergenceEventIds,
        divergenceCount: prior.length + 1,
        maxRecoveryReplays: MAX_RECOVERY_REPLAYS,
        loopIteration: this.passes(),
        deliveryAttempt: this.start.meta.attempt,
        eventLogLength: log.length,
        ...(log.length > 0 ? { eventLogLastEventId: log.at(-1).eventId } : {}),
        isRecoveryReplay: prior.length > 0,
        hasHookInput: this.start.message.hookInput !== undefined,
        hasWaitContinuation: this.start.message.waitContinuation !== undefined,
        errorMessage: message,
      },
    });
  }
  // The passes over the log the delivery began: its replays so far.
  passes() { return this.passCount; }
  // The events of the steps the workflow took ahead that no answer wrote.
  unwritten() {
    const known = [...this.events.values()];
    const has = (id, ...types) => known.some((e) => e.correlationId === id && types.includes(e.eventType));
    return [...this.ahead].filter((id) => this.taken.has(id)).reduce((count, id) => count + Number(!has(id, 'step_started')) + Number(!has(id, 'step_completed', 'step_failed')), 0);
  }
  // A pass that finds nothing for the workflow, or its first replay.
  pass(executionMode = 'retained') {
    this.passCount++;
    return this.log({ level: 'debug', message: 'Starting workflow execution', attributes: { workflowRunId: RUN_ID, loopIteration: this.passes(), eventCount: this.events.size + this.unwritten(), executionMode } });
  }
  // An info record of how the delivery went, as the SDK's runtime.info.
  // A record of the delivery's setup, before its passes.
  first(message, attributes) { this.logs.unshift({ level: 'info', message, attributes }); return this; }
  info(message, attributes) { return this.log({ level: 'info', message, attributes }); }
  // A record of the SDK's run logger (`runtimeLogger.forRun`): with the
  // run and its workflow.
  runLog(level, message, attributes) { return this.log({ level, message, attributes: { workflowRunId: RUN_ID, workflowName: WORKFLOW, ...attributes } }); }
  // The SDK's error that a message past the most deliveries logs before
  // anything else (`runtime.js` > max delivery check).
  maxDeliveries(attempt, max) {
    this.pastMaxDeliveries = true;
    const { errorCode, attribution } = describeError(undefined, 'MAX_DELIVERIES_EXCEEDED');
    return this.runLog('error', `Workflow handler exceeded max deliveries (${attempt}/${max})`, { attempt, errorCode, errorAttribution: attribution });
  }
  // A record of the runtime logger about the run (`workflowRunId`).
  ofRun(level, message, attributes) { return this.log({ level, message, attributes: { workflowRunId: RUN_ID, ...attributes } }); }
  // How the SDK leaves out a delivery on another deployment than its run's
  // (`guardDeploymentAffinity`): its context, and what else it says.
  affinity(level, message, retryCount, attributes) { return this.ofRun(level, message, { pinnedDeploymentId: 'dpl_a', actualDeploymentId: 'dpl_b', retryCount, maxRetries: 3, ...attributes }); }
  // The SDK's warning of a World failure that ends a replay with a
  // redelivery.
  transient(name, message) { return this.runLog('warn', 'Transient world error during replay; redelivering via queue instead of failing the run', { errorName: name, errorMessage: message, deliveryAttempt: this.start.meta.attempt }); }
  // The SDK's debug record of an inline step an earlier delivery left open
  // (`starts` counts its attempts).
  reran(stepId, starts) {
    const { messageId, deliveryCount, attempt, requestId } = this.start.meta;
    return this.ofRun('debug', 'Re-running an open inline step', { correlationId: stepId, starts, messageId, deliveryCount, attempt, ...(requestId ? { requestId } : {}), loopIteration: this.passes() });
  }
  // What the SDK logs as a linger for `kind` ends.
  lingerEnd(message, kind, lingeredMs) { return this.ofRun('debug', message, { kind, lingeredMs }); }
  // What the span records of a refused start hook candidate.
  hookRefused(error) {
    this.attributes = {
      'workflow.start_hook': true,
      ...(this.turbo === false ? { 'workflow.start_hook.first_delivery': true } : {}),
      'workflow.start_hook.trigger': 'run_started',
      'workflow.start_hook.outcome': error.err.sentinel === 'hook_conflict' ? 'rejected' : 'failed',
      ...(error.err.sentinel === 'hook_conflict' ? { 'workflow.start_hook.conflicting_run_id': error.err.conflictingRunId } : { 'workflow.start_hook.error_code': error.err.sentinel }),
    };
    return this;
  }
  // The SDK's warning about a body that ran ahead of a step_started the
  // World refused (`warnStartNotConfirmed`).
  startRefused(stepId, attempt, message) {
    return this.log({ level: 'warn', message: START_REFUSED_WARNING, attributes: { workflowRunId: RUN_ID, stepId, stepName: STEP, attempt, message } });
  }
  // World calls in the current turn. A near-due timer, keyed by the second
  // it was sent, is made once per process, as the SDK's
  // sendNearDueTimerOnce sends it: the core names its key as `once`.
  calls(...calls) {
    const ids = this.sends(...calls);
    if (this.starting) {
      const start = this.starting;
      this.starting = undefined;
      this.steps(start);
      start.forEach((step) => this.ahead.add(step.stepId));
    }
    return ids;
  }
  sends(...calls) {
    return calls.map((call) => {
      const id = ++this.id;
      writtenEvents({ type: 'worldCall', call }).filter((e) => e.eventType === 'step_started' && this.early.has(e.correlationId)).forEach((e) => writtenAhead(e, this.early.get(e.correlationId)));
      // A delivery whose first call writes run_started takes the turbo
      // path, unless the run's creation carries a start hook.
      if (id <= 2 && call.method === 'events.create' && call.input.event.eventType === 'run_started') {
        this.turbo = this.start.message.runInput?.startHook === undefined;
        // It holds the run's creation, which no answer reports.
        if (this.turbo) this.know({ type: 'worldResult', result: ok({ event: { event: slotEvent(1, 'run_created', creationData(this.start.message.runInput), T0) } }) });
      }
      const key = call.method === 'queue.queue' ? call.input.opts?.idempotencyKey : undefined;
      const once = typeof key === 'string' && /^wait:.*:s\d+$/.test(key) ? { once: key } : {};
      this.turn.actions.push({ type: 'worldCall', id, call, ...once });
      this.sent.set(id, call);
      this.expected = call.input.expectedSeqInBand ?? call.input.options?.expectedSeqInBand ?? this.expected;
      return id;
    });
  }
  // The first delivery's own start, beside the read of the run's key, which
  // the core asks for first and lists last.
  startCalls(input) {
    // A start hook candidate's start waits for no step to run beside it.
    if (input.startHook) return this.calls(call.firstStart(newEvent('run_started', creationData(input))), call.key(input.deploymentId));
    const [k, s] = this.calls(call.key(input.deploymentId), call.firstStart(newEvent('run_started', creationData(input))));
    this.turn.actions.push(this.turn.actions.shift());
    return [s, k];
  }
  // Feeds an answer. World results in a row go in one feed, as a host that
  // makes the calls together feeds them.
  feed(answer) {
    const last = this.script.at(-1);
    const results = (feed) => feed.answers.every((a) => a.type === 'worldResult');
    if (answer.type === 'worldResult' && last.feed?.now === this.now && results(last.feed) && last.turn.actions.every((action) => action.type === 'runStarted')) last.feed.answers.push(answer);
    else {
      this.turn = { actions: [] };
      this.script.push({ feed: { now: this.now, answers: [answer] }, turn: this.turn });
    }
    this.know(answer);
    return this;
  }
  answer(id, result) {
    const call = this.sent.get(id);
    // A lone write goes out as an events.create (see `call.batch`), so the
    // World answers its one item as it answers a create.
    if (call?.method === 'events.create' && result.ok?.eventBatch) result = loneAnswer(result.ok.eventBatch);
    if (result.err) (this.refused ??= new Set()).add(call);
    this.ended(call, result);
    this.committed(call, result);
    // A read of the whole log replaces the log in hand.
    if (call?.method === 'events.list' && !call.input.pagination?.cursor && call.input.runId === RUN_ID && call.input.pagination?.sortOrder !== 'desc') this.events.clear();
    this.feed({ type: 'worldResult', id, result });
    // The attempts that waited for the run's own start may write to it once
    // it is there, as the SDK's `runReadyBarrier`.
    const started = this.turbo && call?.method === 'events.create' && call.input.event.eventType === 'run_started' && call.input.options?.skipPreload;
    if (started && result.err?.sentinel !== 'in_band_superseded') this.turn.actions.push({ type: 'runStarted' });
    return this;
  }
  // The read of the log a pass that created steps or waits, or that holds a
  // hook or a rate limit or lock call open, makes before it parks, as the
  // SDK's `loadAfter` (`wroteSomething`): `landed` holds what
  // another writer wrote since.
  parkRead(landed = []) {
    const [r] = this.calls(call.list());
    return this.answer(r, ok({ events: eventsPage({ data: [...this.events.values(), ...landed] }) }));
  }
  // The run ends a write the World took records, which the delivery's end
  // reports for the host's lifecycle hooks.
  ended(call, result) {
    const end = (e) => {
      const type = e.eventType;
      if (type !== 'run_completed' && type !== 'run_failed') return;
      const failed = type === 'run_failed';
      this.runEnded.push({
        runId: call.input.runId, workflowName: WORKFLOW, status: failed ? 'failed' : 'completed',
        ...(failed && e.data?.error ? { error: e.data.error } : {}),
        ...(failed && e.data?.errorCode ? { errorCode: e.data.errorCode } : {}),
      });
    };
    if (call?.method === 'events.create' && result.ok?.event?.event) end(call.input.event);
    if (call?.method === 'events.createBatch' && result.ok?.eventBatch) {
      call.input.events.forEach((e, i) => { if (result.ok.eventBatch.results?.[i]?.ok) end(e); });
    }
  }
  // Records what the delivery's own committed events settle, as the SDK's
  // `noteCommitted`: the run's end (`recordTerminalRun`), and the waits
  // whose own timers have nothing left to do (`recordCompletedWait`).
  committed(call, result) {
    // Not the writes the SDK makes outside its delivery's writer: a setup
    // failure's and an earlier spec's.
    if (!(call?.input?.inBand ?? call?.input?.options?.inBand)) return;
    const own = call?.method === 'events.create' ? [result.ok?.event?.event] : call?.method === 'events.createBatch' ? (result.ok?.eventBatch?.results ?? []).map((r) => r.ok?.event) : [];
    for (const e of own.filter(Boolean)) {
      if (e.eventType === 'run_completed' || e.eventType === 'run_failed') this.consumed = { slot: 0, terminal: true };
      if (['wait_completed', 'rate_acquired', 'lock_acquired'].includes(e.eventType)) this.completedWaits = [...this.completedWaits.filter((id) => id !== e.correlationId), e.correlationId];
    }
  }
  // The position a clean suspension records, as the SDK's delivery does
  // once it armed its timers: the highest slot of the log, the earliest
  // open wait and whether a lock call waits (`openWaits`, `nextTimerAt`).
  position() {
    const events = [...this.events.values()].sort((a, b) => (a.eventId < b.eventId ? -1 : 1));
    if (events.some((e) => ['run_completed', 'run_failed', 'run_cancelled'].includes(e.eventType))) return { slot: 0, terminal: true };
    const over = new Set(events.filter((e) => ['wait_completed', 'rate_acquired', 'rate_failed', 'lock_acquired', 'lock_failed'].includes(e.eventType)).map((e) => e.correlationId));
    const open = new Map();
    for (const e of events) {
      if (!e.correlationId || over.has(e.correlationId)) continue;
      if (e.eventType === 'wait_created') open.set(e.correlationId, e.data.resumeAt);
      if (e.eventType === 'rate_created' && e.data.acquireAt !== undefined) open.set(e.correlationId, e.data.acquireAt);
      if (e.eventType === 'lock_created') open.set(e.correlationId, e.data.retryAt ?? Infinity);
    }
    const slots = events.map((e) => (/^evnt_\d{26}$/.test(e.eventId) ? Number(e.eventId.slice(5)) : 0));
    const at = Math.min(...[...open.values()].filter(Number.isFinite));
    return {
      slot: Math.max(0, ...slots),
      ...(Number.isFinite(at) ? { nextTimerAt: at } : {}),
      ...([...open.keys()].some((id) => id.startsWith('lock_')) ? { waitsOnLock: true } : {}),
    };
  }
  // What the process remembers of the run as the delivery ends with
  // `outcome`, when that changed: a clean suspension records its position,
  // and an ended run found under the replay is recorded as ended.
  remembered(outcome, fields) {
    // As `writeMaxDeliveriesFailure`, which records nothing.
    if (this.pastMaxDeliveries) return {};
    const logged = (message) => this.logs.some((record) => record.message === message);
    if (fields.exitReason !== undefined || logged('Workflow replay diverged; replaying again from a fresh load before declaring the event log corrupted')) {
      if (!this.consumed?.terminal) this.consumed = undefined;
    }
    if (logged('Run already finished during replay, skipping') || logged('Run reached terminal event, exiting')) this.consumed = { slot: 0, terminal: true };
    const replays = this.script.flatMap((step) => step.feed?.answers ?? []).filter((a) => a.type === 'replayed');
    if (outcome.type === 'ack' && !this.consumed?.terminal && replays.at(-1)?.result.type === 'suspended') this.consumed = this.position();
    const refused = fields.exitReason?.startsWith('superseded:') ? { fenceRefusals: (this.start.memory?.fenceRefusals ?? 0) + 1 } : {};
    const memory = {
      ...refused,
      ...(this.start.memory?.repeatedSteps ? { repeatedSteps: this.start.memory.repeatedSteps } : {}),
      ...(this.consumed ? { consumed: this.consumed } : {}),
      ...(this.completedWaits.length > 0 ? { completedWaits: this.completedWaits } : {}),
      ...(this.start.memory?.invocation ? { invocation: this.start.memory.invocation } : {}),
    };
    return JSON.stringify(memory) === JSON.stringify(this.start.memory ?? {}) ? {} : { memory };
  }
  // What the delivery's span gains (`spanAttributes` in the SDK's
  // `runtime/spec9/delivery.js`): what a delivery with nothing to do was,
  // and, once a delivery that may owe earlier messages suspended, how many
  // it sent again (`reportResends`).
  spanAttributes(exitReason) {
    const { meta, message } = this.start;
    const attributes = { ...this.runAheadAttributes(), ...this.attributes };
    if (exitReason?.startsWith('superseded:')) attributes['workflow.superseded'] = true;
    if (exitReason === 'start-conflict-restart') attributes['workflow.start_conflict_restart'] = true;
    if (message.waitContinuation?.resumeAtMs !== undefined) Object.assign(attributes, { 'workflow.noop_delivery': true, 'workflow.noop_delivery.reason': 'hop' });
    const events = [...this.events.values()];
    const calls = [...this.sent.values()];
    const starts = calls.some((c) => c.method === 'events.create' && c.input.event.eventType === 'run_started' && !this.refused?.has(c));
    const replayedFirst = message.runInput !== undefined && meta.deliveryCount === 1 && !starts && events.some((e) => e.eventType === 'run_started');
    if (replayedFirst) attributes['workflow.replayed_first_delivery'] = true;
    const suspended = this.script.some((step) => step.feed?.answers.some((a) => a.type === 'replayed' && a.result.type === 'suspended'));
    if (suspended && (message.recovery || meta.deliveryCount !== 1 || replayedFirst)) {
      const resent = calls.flatMap((c) => (c.method === 'queue.queueBatch' ? c.input.items : [])).filter((item) => item.message.stepResent);
      attributes['workflow.reenqueue.count'] = resent.length;
      attributes['workflow.reenqueue.skipped_too_old'] = this.tooOld ?? 0;
      if (message.recovery) attributes['workflow.reenqueue.recovery'] = true;
    }
    return Object.keys(attributes).length > 0 ? { attributes } : {};
  }
  // A replay, beside the write of the outcome it takes when the delivery ran
  // the step ahead. `inPass` is one more activation in the pass, for what
  // the core settled in it.
  replay(jobs, { inPass = false } = {}) {
    if (jobs.at(-1)?.correlationId) this.taken.add(jobs.at(-1).correlationId);
    const outcome = (e) => (e?.eventType === 'step_completed' || e?.eventType === 'step_failed') && e.correlationId === jobs.at(-1)?.correlationId && this.ahead.has(e.correlationId);
    const beside = this.script.map((entry) => entry.turn).findLast((turn) => turn?.actions.some(({ type, call }) => type === 'worldCall' && [call.input.event, ...(call.input.events ?? [])].some(outcome)));
    if (beside) beside.actions.flatMap(writtenEvents).filter(outcome).forEach((e) => writtenAhead(e, this.feedTime(beside)));
    (beside ?? this.turn).actions.push({ type: 'replay', jobs });
    return inPass ? this : this.pass(jobs[0]?.type === 'startWorkflow' ? 'replay' : 'retained');
  }
  replayed(result) { return this.feed({ type: 'replayed', result }); }
  command(command, reply) { this.script.push({ command, reply }); return this; }
  // Steps the host starts, while the orchestrator waits on them until
  // `until`.
  steps(start = [], until) {
    if (start.length > 0) this.boundary();
    const written = this.turn;
    const beside = this.besideWrite(start);
    if (beside) start.forEach((step) => this.ahead.add(step.stepId));
    if (beside) beside.actions.flatMap(writtenEvents).forEach((e) => writtenAhead(e, this.feedTime(beside)));
    const now = this.now;
    this.turn = beside ?? written;
    if (beside) this.now = this.feedTime(beside);
    this.turn.actions.push(...start);
    this.watch();
    this.waitUntil(until);
    this.turn = written;
    this.now = now;
    return this;
  }
  // The time of the feed that led to `turn`.
  feedTime(turn) { return this.script.find((entry) => entry.turn === turn)?.feed?.now ?? this.now; }
  // Steps of a boundary that start before the write of their creation,
  // which waits for the writer.
  startEarly(...steps) {
    this.boundary();
    this.turn.actions.push(...steps);
    steps.forEach((step) => { this.ahead.add(step.stepId); this.early.set(step.stepId, this.now); });
    this.contexts = 2;
    return this;
  }
  // The run-ahead of the delivery stops for good, and the span says why the
  // writes behind it were refused.
  stopAhead({ disabled = true } = {}) {
    this.runAhead = { 'workflow.run_ahead.failure_stops': 1 };
    this.contexts ??= 1;
    if (disabled) {
      // The span keeps what the delivery recorded, unless a boundary after
      // it starts over records its own.
      this.beforeStop = this.runAheadAttributes();
      this.stopped = true;
      this.speculative = false;
      this.boundaries = this.runAhead = this.contexts = undefined;
      this.ahead.clear();
      this.early.clear();
    }
    return this;
  }
  // Counts a boundary that runs steps inline by what it observed: open hooks
  // (a host that doesn't say which the workflow waits on leaves them unknown), steps their own deliveries run and waits due soon, none
  // of them for an inert one.
  boundary() {
    if (this.start.limits?.maxInlineSteps === 0) return;
    const events = [...this.events.values()];
    const over = (types) => new Set(events.filter((e) => types.includes(e.eventType)).map((e) => e.correlationId));
    const open = (type, ends) => events.filter((e) => e.eventType === type && !over(ends).has(e.correlationId));
    const hook = open('hook_created', ['hook_disposed', 'hook_conflict']).length > 0;
    const externalStep = open('step_created', ['step_completed', 'step_failed', 'step_started']).some((e) => !e.data.inline);
    const waitDue = open('wait_created', ['wait_completed']).some((e) => e.data.resumeAt <= this.now + 30_000);
    const counts = (this.boundaries ??= { inert: 0, speculative: 0, unknownHook: 0, externalStep: 0, waitDue: 0, ahead: 0, drained: 0 });
    const inert = !hook && !externalStep && !waitDue;
    if (inert) counts.inert++;
    counts.speculative += Number(Boolean(this.speculative));
    counts.unknownHook += Number(hook);
    counts.externalStep += Number(externalStep);
    counts.waitDue += Number(waitDue);
    if (this.start.limits?.runAheadDepth === 0 || this.stopped) return;
    if (inert || this.speculative) counts.ahead++;
    else counts.drained++;
  }
  // What the span records of them, and of the writes sent ahead.
  runAheadAttributes() {
    const counts = this.boundaries;
    if (!counts) return this.beforeStop ?? {};
    const depth = this.stopped ? 0 : (this.start.limits?.runAheadDepth ?? RUN_AHEAD_DEPTH);
    const zero = (...names) => Object.fromEntries(names.map((name) => [`workflow.${name}`, 0]));
    return {
      ...zero('out_of_band.observed_hook_boundaries', 'out_of_band.abort_signal_boundaries', 'out_of_band.system_hook_boundaries',
        'run_ahead.depth_cap_steps', 'run_ahead.failure_stops', 'run_ahead.hazard_stops', 'run_ahead.repairs',
        ...['feed', 'outcome', 'creation', 'response', 'read'].map((cause) => `run_ahead.repairs.${cause}`),
        'run_ahead.repair_ms', 'run_ahead.repairs_retained', 'run_ahead.repair_reads'),
      'workflow.out_of_band.inert_boundaries': counts.inert,
      'workflow.out_of_band.speculative_boundaries': counts.speculative,
      'workflow.out_of_band.unknown_hook_boundaries': counts.unknownHook,
      'workflow.out_of_band.external_step_boundaries': counts.externalStep,
      'workflow.out_of_band.wait_due_boundaries': counts.waitDue,
      'workflow.run_ahead.speculative_decisions': Boolean(this.speculative),
      'workflow.run_ahead.depth': depth,
      'workflow.run_ahead.boundaries': counts.ahead,
      'workflow.run_ahead.drained_boundaries': counts.drained,
      'workflow.run_ahead.contexts_max': this.contexts ?? (this.ahead.size > 0 ? 1 : 0),
      ...this.runAhead,
    };
  }
  // The turn whose write starts these steps, when they start beside it: the
  // SDK creates the steps of a boundary ahead (`runAhead.create`) when it
  // writes nothing else there, no hook is open unless the run's decisions
  // may be speculative, and the delivery still runs steps ahead.
  besideWrite(start) {
    const limits = this.start.limits ?? {};
    if (start.length === 0 || limits.runAheadDepth === 0 || limits.maxInlineSteps === 0 || this.stopped) return undefined;
    const starting = (e) => e.eventType === 'step_started' && e.data.attempt === 1;
    const turn = this.script.map((entry) => entry.turn).findLast((turn) => turn?.actions.some((action) => writtenEvents(action).some((e) => starting(e) && e.correlationId === start[0].stepId)));
    if (!turn?.actions.flatMap(writtenEvents).every(starting)) return undefined;
    const events = [...this.events.values()];
    const disposed = new Set(events.filter((e) => e.eventType === 'hook_disposed').map((e) => e.correlationId));
    const open = events.some((e) => e.eventType === 'hook_created' && !disposed.has(e.correlationId));
    if (this.start.optimizations?.optimisticInlineStart === false) {
      // The start waits for its write, and its outcome still runs ahead.
      start.forEach((step) => this.ahead.add(step.stepId));
      return undefined;
    }
    return open && !this.speculative ? undefined : turn;
  }
  stepDone(stepId, outcome, codeStartedAt) { return this.feed({ type: 'stepDone', stepId, outcome, ...(codeStartedAt === undefined ? {} : { codeStartedAt }) }); }
  // The span attributes of a step whose outcome the feed brought.
  stepAttributes(stepId, attributes) { this.turn.actions.push({ type: 'stepAttributes', stepId, attributes }); return this; }
  // A wait in the delivery.
  wait(until) {
    if (this.push) this.watch();
    return this.waitUntil(until);
  }
  // The wait's timer fires at `now`; a wait already over needs none.
  woke(now) {
    this.now = now;
    if (this.wake && now >= this.wake.at) {
      const { id } = this.wake;
      this.wake = undefined;
      this.feed({ type: 'fired', id });
    }
    return this;
  }
  // The World pushes another writer's events at `now`.
  pushed(now, events) { this.now = now; return this.feed({ type: 'events', events: events.map(({ eventId, eventType, correlationId }) => ({ eventId, eventType, correlationId })) }); }
  done(outcome, fields = {}) {
    const runEnded = this.runEnded.length > 0 ? { runEnded: this.runEnded } : {};
    if (fields.exitReason?.startsWith('superseded:')) this.info('Orchestrator write refused by the in-band fence; sending the messages its own writes owe and redelivering the message', { workflowRunId: RUN_ID, loopIteration: this.passes(), unsentStepMessages: 0, expectedSeqInBand: this.expected });
    if (this.drained) this.log({ level: 'debug', message: 'World error; draining queued in-band writes before deciding more', attributes: { workflowRunId: RUN_ID, ...this.drained } });
    const span = this.spanAttributes(fields.exitReason);
    if (span.attributes?.['workflow.replayed_first_delivery']) this.first('First delivery found the run already started by an earlier delivery of its message; re-sending what that delivery may have left unsent', { workflowRunId: RUN_ID, ...(this.start.meta.requestId ? { requestId: this.start.meta.requestId } : {}) });
    const logs = this.logs.length > 0 ? { logs: this.logs } : {};
    this.turn.actions.push({ type: 'done', outcome, ...this.remembered(outcome, fields), ...span, ...fields, ...runEnded, ...logs, ...this.turboReport() });
    return this;
  }
  // What the delivery's span records of the SDK's turbo path: whether it
  // took it (`startFirst` without a start hook), and the age of a first
  // message the SDK finds too old for it (`isTurboFirstDeliveryAgeAdmitted`).
  turboReport() {
    const age = this.turboSkippedAge();
    return { ...(this.turbo ? { turbo: true } : {}), ...(age !== undefined ? { turboSkippedMessageAgeMs: age } : {}) };
  }
  turboSkippedAge() {
    const { meta, message, now } = this.start;
    const tooOld = message.runInput !== undefined && (meta.deliveryCount ?? 1) === 1 && meta.createdAt !== undefined
      && !isTurboFirstDeliveryAgeAdmitted(new Date(meta.createdAt), now);
    return tooOld ? now - meta.createdAt : undefined;
  }
  watch() {
    if (this.watching) return;
    this.watching = true;
    const limits = this.start.limits ?? {};
    const poll = limits.orchestratorPollInterval ?? POLL_INTERVAL;
    if (this.push) this.turn.actions.push({ type: 'watch', runId: RUN_ID, afterSlot: this.knownSlot });
    const interval = this.push ? Math.max(limits.orchestratorFeedPollInterval ?? FEED_POLL_INTERVAL, poll) : poll;
    if (poll > 0) this.armPoll(this.now + interval);
  }
  // The poll's timer fires at its time: the feed reads the log's tail, with
  // the read deadline's timer unless the limits turn it off.
  poll() {
    this.now = this.pollAt;
    this.feed({ type: 'fired', id: this.pollTimer });
    const [list] = this.calls(call.list());
    const timeout = this.start.limits?.orchestratorReadTimeout ?? READ_TIMEOUT;
    if (timeout > 0) {
      this.deadline = { id: ++this.id, at: this.now + timeout };
      this.turn.actions.push({ type: 'timer', ...this.deadline });
    }
    return list;
  }
  // The poll's read deadline passes: the poll is abandoned, and the next
  // is armed at the poll interval.
  pollTimedOut(read) {
    this.now = this.deadline.at;
    this.feed({ type: 'fired', id: this.deadline.id });
    this.deadline = undefined;
    this.turn.actions.push({ type: 'cancelCall', id: read });
    this.armPoll(this.now + (this.start.limits?.orchestratorPollInterval ?? POLL_INTERVAL));
    return this;
  }
  armPoll(at) {
    this.pollAt = at;
    this.pollTimer = ++this.id;
    this.turn.actions.push({ type: 'timer', id: this.pollTimer, at });
  }
  // The World's push goes up or down at `now`. Down, the feed polls at the
  // interval without a push, sooner than its next poll.
  watched(now, live) {
    this.now = now;
    this.feed({ type: 'watched', live });
    const poll = this.start.limits?.orchestratorPollInterval ?? POLL_INTERVAL;
    if (!live && poll > 0 && this.pollAt > now + poll) this.armPoll(now + poll);
    return this;
  }
  waitUntil(until) {
    if (until === undefined || until <= this.now || this.wake?.at === until) return this;
    this.wake = { id: ++this.id, at: until };
    this.turn.actions.push({ type: 'timer', ...this.wake });
    return this;
  }
  // The highest slot of the run's log the answers name.
  know(value) {
    if (Array.isArray(value)) return value.forEach((item) => this.know(item));
    if (value === null || typeof value !== 'object') return;
    const slot = typeof value.eventId === 'string' && value.runId === RUN_ID && /^evnt_\d{26}$/.test(value.eventId) ? Number(value.eventId.slice(5)) : 0;
    this.knownSlot = Math.max(this.knownSlot, slot);
    if (typeof value.eventId === 'string' && value.runId === RUN_ID && value.eventType) this.events.set(value.eventId, value);
    Object.values(value).forEach((item) => this.know(item));
  }
  write(source) {
    // A turbo delivery's run starts, for its workflow and its steps, when the
    // delivery does, unless it read the run after its start was refused.
    if (this.turbo && ![...this.refused ?? []].some((call) => call.input.event?.eventType === 'run_started')) {
      for (const action of this.script.flatMap((entry) => entry.turn?.actions ?? [])) {
        for (const job of action.type === 'startStep' ? [action] : action.jobs ?? []) if (job.run) job.run = { ...job.run, startedAt: this.start.now };
      }
    }
    writeFileSync(`${OUT}/${this.file}.json`, JSON.stringify({ name: this.name, source, kind: 'delivery', ...onHost(this.start), script: this.script }, null, 2) + '\n');
  }
}

const SPEC9 = '@workflow/core 5.13.2 runtime/spec9/delivery.js';
const GW = 'go-workflow worlds/core';
const ok = (value) => ({ ok: value });
const err = (sentinel, message) => ({ err: { code: 'conflict', sentinel, message } });

// An `events.list` page: more follows while it has a cursor, and its
// snapshot holds as many slots as in-band ones.
const eventsPage = ({ data, cursor, seqInBand, maxEvents, hasMore = Boolean(cursor) }) => ({
  data,
  ...(cursor ? { cursor } : {}),
  hasMore,
  ...(seqInBand !== undefined ? { snapshot: { seq: seqInBand, seqInBand } } : {}),
  ...(maxEvents !== undefined ? { maxEvents } : {}),
});

const call = {
  // The run's metadata, without its payloads, as the SDK's delivery reads
  // it (`runs.get(runId, { resolveData: 'none' })`).
  runsGet: () => ({ method: 'runs.get', input: { runId: RUN_ID, resolveData: 'none' } }),
  list: () => ({ method: 'events.list', input: { runId: RUN_ID, resolveData: 'skip-step-inputs' } }),
  // The log's events after `cursor`.
  listAfter: (cursor) => ({ method: 'events.list', input: { runId: RUN_ID, pagination: { cursor }, resolveData: 'skip-step-inputs' } }),
  key: (deploymentId = '') => ({ method: 'runs.getEncryptionKey', input: { runId: RUN_ID, deploymentId } }),
  create: (newEvent, eventCount, seqInBand) => ({ method: 'events.create', input: { runId: RUN_ID, event: newEvent, options: { eventCount, inBand: true, expectedSeqInBand: seqInBand } } }),
  // The run_started a run's first delivery writes without reading the log,
  // which asks the World for no preload (`skipPreload`).
  firstStart: (newEvent) => ({ method: 'events.create', input: { runId: RUN_ID, event: newEvent, options: { eventCount: 1, inBand: true, expectedSeqInBand: 1, skipPreload: true } } }),
  // The in-band write of `events`: an events.createBatch, or, for a lone
  // event, an events.create, as the SDK's in-band writer sends "a lone
  // write as itself, never as a batch of one".
  batch: (events, eventCount, seqInBand) =>
    events.length === 1
      ? call.create(events[0], eventCount, seqInBand)
      : { method: 'events.createBatch', input: { runId: RUN_ID, inBand: true, expectedSeqInBand: seqInBand, eventCount, events } },
  queueBatch: (items) => ({ method: 'queue.queueBatch', input: { queueName: QUEUE, items } }),
};
// The answer to a lone write sent as an events.create, from the answer a
// batch of it would get: its one item's result or refusal, with the events
// the batch reported from the slots it skipped.
const loneAnswer = ({ results, events, hasMore }) => {
  const [item] = results;
  if (item.err) return item;
  return ok({ event: { ...item.ok, ...(events?.length ? { events } : {}), ...(hasMore ? { hasMore } : {}) } });
};
const newEvent = (eventType, data, correlationId) => {
  measured(eventType, data, correlationId);
  return { eventType, ...(data === undefined ? {} : { data }), ...(correlationId ? { correlationId } : {}), specVersion: 9 };
};
// The SDK sends an event it writes ahead of its commit with the time the
// workflow reads from it (`occurredAt`), and an awaited write with none.
const writtenAhead = (event, occurredAt = NOW) => { event.occurredAt ??= occurredAt; return event; };
const writtenEvents = ({ type, call }) => (type === 'worldCall' ? [call.input.event ?? [], call.input.events ?? []].flat() : []);
// Sets the latency telemetry of a start whose outcome records none, as the
// SDK sets it on the span of any attempt that measures it.
const spanLatency = (start, telemetry) => { start[0].latency = telemetry; return start; };
// The host's latest start of each step, and the latency telemetry it
// carries for the step's span: the telemetry its outcome records, as the
// SDK sets it on the span before the step's code runs.
const startActions = new Map();
const LATENCY_FIELDS = ['ttfs', 'stso', 'stepCount', 'eventCount', 'rsfs', 'finalSchedulingReplay', 'optimizations'];
const measured = (eventType, data, correlationId) => {
  if ((eventType !== 'step_completed' && eventType !== 'step_failed') || !data?.optimizations) return;
  const start = startActions.get(correlationId);
  if (start) start.latency = Object.fromEntries(LATENCY_FIELDS.filter((k) => data[k] !== undefined).map((k) => [k, data[k]]));
};
const eventResult = (e) => ok({ event: { event: e, allocated: 1 } });
const batchResult = (events) => ok({ eventBatch: { results: events.map((e) => ({ ok: { event: e, allocated: 1 } })) } });
// A step's message, as the SDK's stepDispatchMessage builds it.
const stepMessage = (id, { resent = false, createdAt = NOW, maxRetries = 2, runFields = {}, created = createdEvents[id] } = {}) => ({
  message: {
    runId: RUN_ID, runSpecVersion: 9, stepId: id, stepName: STEP,
    ...(resent ? { stepResent: true } : {}), stepCreatedAt: createdAt,
    stepCreatedEventId: created.eventId,
    ...(!resent && (runFields.specVersion ?? 9) >= 3 && created.data.input.length * 3 / 4 <= 128 * 1024 ? { stepInput: { input: created.data.input } } : {}),
    runContext: runContext(run(runFields)),
  },
  opts: stepOpts(id, maxRetries),
});
// A step message's options: its key, and a retention that outlives its retries.
const stepOpts = (id, maxRetries = 2) => ({ idempotencyKey: stepDispatchIdempotencyKey(id, STEP), retentionSeconds: (maxRetries === 0 ? DAY : 7 * DAY) / 1000, specVersion: 9 });
const runContext = (r) => ({
  deploymentId: r.deploymentId ?? '', specVersion: r.specVersion || 1,
  ...(r.startedAt ? { startedAt: r.startedAt } : {}),
  rootRunId: r.attributes?.$rootRunId ?? r.runId,
});
// The run as workflow and step code see it; its start is its run_started's
// unless a vector sets it.
let runStartedAt = T0 + 50;
let rootRunId = RUN_ID;
const runInfo = (specVersion = runSpec) => ({
  runId: RUN_ID, workflowName: WORKFLOW, deploymentId: '', startedAt: runStartedAt, rootRunId,
  url: '', encryption: false, streamPrefix: `${RUN_ID.replace('wrun_', 'strm_')}_user`, specVersion,
});
// The jobs of a replay of the run from its start: the SDK discards the
// workflow it holds and calls the workflow function again.
const activation = (...jobs) => [{ type: 'startWorkflow', at: CLOCK, input: val(INPUT), run: runInfo() }, ...jobs];
// The jobs of a replay of the workflow the SDK holds, since the last.
const resumed = (...jobs) => jobs;
const schedule = (name = STEP) => ({ type: 'step', stepName: name, input: val(STEP_INPUT) });
const scheduled = (correlationId) => ({ type: 'stepScheduled', correlationId });

// Reads the run and its log in one page.
const read = (v, runFields, events, seqInBand = 2, key = true) => {
  if (!key) return readAgain(v, runFields, events, seqInBand);
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run(runFields) }));
  {
    const [list, k] = v.calls(call.list(), call.key(runFields.deploymentId));
    v.answer(list, ok({ events: eventsPage({ data: events, seqInBand }) })).answer(k, ok({ encryptionKey: null }));
  }
};
// Reads the run and its log in one page whose cursor, `c1`, a read of the
// log's tail starts after.
const readHeld = (v, runFields, events, seqInBand = 2) => {
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run(runFields) }));
  const [list, k] = v.calls(call.list(), call.key(runFields.deploymentId));
  v.answer(list, ok({ events: eventsPage({ data: events, seqInBand, cursor: 'c1', hasMore: false }) })).answer(k, ok({ encryptionKey: null }));
};
// Reads the log again after other writers' events, as the SDK's loadAfter
// reads only its tail, after the cursor of the log in hand, under the read
// deadline of its readWithDeadline: a timer the read never meets. `events`
// are those after the cursor.
const readAfter = (v, events, cursor = 'c1') => {
  const [list] = v.calls(call.listAfter(cursor));
  const timeout = v.start.limits?.orchestratorReadTimeout ?? READ_TIMEOUT;
  if (timeout > 0) v.turn.actions.push({ type: 'timer', id: ++v.id, at: v.now + timeout });
  v.answer(list, ok({ events: eventsPage({ data: events, cursor: `${cursor}+`, hasMore: false }) }));
};
// Reads the run and its whole log again after other writers' events when
// the log in hand has no cursor, as the SDK's loadAfter falls back to a full
// load, which has no read deadline.
const readAgain = (v, runFields, events, seqInBand) => {
  const [get, list] = v.calls(call.runsGet(), call.list());
  v.answer(get, ok({ run: run(runFields) })).answer(list, ok({ events: eventsPage({ data: events, seqInBand }) }));
};
// Reads the log again as a delivery starts over in place: it keeps the run it
// read when its message names no spec version, as the SDK does.
const readInPlace = (v, events, seqInBand) => {
  const [list] = v.calls(call.list());
  v.answer(list, ok({ events: eventsPage({ data: events, seqInBand }) }));
};
// Declares new steps, then queues their messages.
const declare = (v, steps, eventCount, seqInBand) => {
  const events = steps.map((id) => newEvent('step_created', stepCreatedData(STEP, true), id));
  const [b] = v.calls(call.batch(events, eventCount, seqInBand));
  v.answer(b, batchResult(steps.map((id) => stepCreated(id, NOW, STEP, true))));
  return steps;
};
const queue = (v, messages) => {
  const [q] = v.calls(call.queueBatch(messages));
  v.answer(q, ok({ queuedBatch: messages.map(() => ({ ok: {} })) }));
};

// 1. The first orchestrator starts the run and schedules its first step.
{
  const v = new Vector('orchestrator-first-step', "a run's first orchestrator starts it and queues its first step", deliveryStart());
  read(v, { status: 'pending' }, [runCreated()], 1);
  const started = runStarted();
  const [s] = v.calls(call.create(newEvent('run_started'), 1, 1));
  v.answer(s, eventResult(started));
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  declare(v, [ids[0]], 2, 2);
  queue(v, [stepMessage(ids[0])]);
  v.parkRead().done({ type: 'ack' }).write(`${SPEC9} > runWorkflowDelivery; ${GW} messages_test.go TestStepMessageCarriesTheStepsCreationOnItsFirstAttemptOnly`);
}

// The log is read once more before a delivery that created steps or waits
// parks: what landed since the workflow decided is acted on now.
{
  const v = new Vector('orchestrator-landed-before-park', 'an event that landed after the workflow decided is taken before the delivery parks', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  declare(v, [ids[0]], 2, 2);
  queue(v, [stepMessage(ids[0])]);
  const cancelled = event('run_cancelled', {}, NOW);
  v.parkRead([cancelled]).log({ level: 'debug', message: 'Run reached terminal event, exiting', attributes: { workflowRunId: RUN_ID, eventId: cancelled.eventId, eventType: 'run_cancelled' } }).done({ type: 'ack' }).write(`${SPEC9} > handleOrchestratorSuspension (wroteSomething)`);
}

// 2. Two steps scheduled together are declared in one batch and queued together.
{
  const v = new Vector('orchestrator-parallel-steps', 'steps a workflow schedules together are declared in one write', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.command(schedule(), scheduled(ids[1]));
  v.replayed({ type: 'suspended' });
  declare(v, [ids[0], ids[1]], 2, 2);
  queue(v, [stepMessage(ids[0]), stepMessage(ids[1])]);
  v.parkRead().done({ type: 'ack' }).write(`${SPEC9} > runWorkflowDelivery; ${GW} execution_test.go TestBatchChunksKeepsABatchWithinItsEventAndByteLimits`);
}

// 2a. On a World without batches, the events are written one at a time.
{
  const v = new Vector('orchestrator-no-batch', 'on a World without events.createBatch, steps scheduled together are declared one write at a time', deliveryStart({ methods: [] }));
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.command(schedule(), scheduled(ids[1]));
  v.replayed({ type: 'suspended' });
  const [a] = v.calls(call.create(newEvent('step_created', stepCreatedData(STEP, true), ids[0]), 2, 2));
  v.answer(a, eventResult(stepCreated(ids[0], NOW, STEP, true)));
  const [b] = v.calls(call.create(newEvent('step_created', stepCreatedData(STEP, true), ids[1]), 3, 3));
  v.answer(b, eventResult(stepCreated(ids[1], NOW, STEP, true)));
  queue(v, [stepMessage(ids[0]), stepMessage(ids[1])]);
  v.parkRead().done({ type: 'ack' }).write(`${SPEC9} > runWorkflowDelivery; runtime/spec9/in-band-writer.js > InBandWriter (supportsBatch)`);
}

// 2b. A World without the in-band fence gets no writes.
{
  const v = new Vector('orchestrator-no-fence', 'an orchestrator on a World without the in-band fence writes nothing and asks for the message again', deliveryStart({ capabilities: { inBandFence: false } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  v.done({ type: 'retry', message: 'Spec version 9 runs require the in-band writer fence (`capabilities.inBandFence`), which the configured World does not declare. A World that has not implemented the fence should declare `specVersion: mintedSpecVersion()`, which creates spec 8 runs. Once it returns `snapshot: { seq, seqInBand }` from `events.list` and refuses a stale in-band write with `InBandSupersededError` (412), it can declare `capabilities.inBandFence: true` and `specVersion: mintedSpecVersion(process.env, { inBandFence: true })`, which creates spec 9 runs by default (`WORKFLOW_SPEC_VERSION=8` opts out), or spec 10 runs once it also declares `capabilities.rateLimits` and passes `rateLimits: true`. See "Building a World" in the Workflow docs.' })
    .write('@workflow/core 5.13.2 runtime/world-compatibility.js > assertWorldSupportsInBandFence; runtime/spec9/in-band-writer.js > InBandWriter');
}

// 3. A step's result resolves and the workflow completes.
{
  const v = new Vector('orchestrator-completes', "a step's result resolves and the run completes", deliveryStart());
  const log = [runCreated(), runStarted(), stepCreated(ids[0]), stepStarted(ids[0], T0 + 70), stepCompleted(ids[0], '[42]', T0 + 80)];
  read(v, {}, log, 4);
  v.replay(activation({ type: 'stepCompleted', at: T0 + 80, correlationId: ids[0], output: val('[42]') }));
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'completed', output: val('[{"total":1},42]') });
  const end = newEvent('run_completed', { output: b64('devl[{"total":1},42]') });
  const [c] = v.calls(call.create(end, 5, 4));
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${SPEC9} > runWorkflowDelivery`);
}

// 4. A failed step resolves as an error, and the workflow fails the run.
{
  const boom = await stepErrorText(new errs.FatalError('declined'));
  const v = new Vector('orchestrator-fails', 'a failed step resolves as an error and the workflow fails the run', deliveryStart());
  const log = [runCreated(), runStarted(), stepCreated(ids[0]), stepStarted(ids[0], T0 + 70), stepFailed(ids[0], boom, T0 + 80)];
  read(v, {}, log, 4);
  v.replay(activation({ type: 'stepFailed', at: T0 + 80, correlationId: ids[0], error: val(boom) }));
  v.command(schedule(), scheduled(ids[0]));
  const failure = new Error('order failed', { cause: new TypeError('card declined') });
  const thrown = await stepErrorText(failure);
  // The host reports the error it threw, and the core logs the run's
  // failure as the SDK's failRun does before its write.
  const stack = 'Error: order failed\n    at order (workflows/order.ts:3:9)';
  const errorCode = classifyRunError(failure);
  v.replayed({ type: 'failed', error: val(thrown), errorCode, report: { name: failure.name, message: failure.message, stack, cause: formatErrorCauseChain(failure) } });
  v.log({ level: 'error', message: 'Error while running workflow', attributes: { workflowRunId: RUN_ID, errorCode, errorName: failure.name, errorMessage: failure.message, errorStack: stack, errorCause: formatErrorCauseChain(failure) } });
  const end = newEvent('run_failed', { error: b64('devl' + thrown), errorCode });
  const [c] = v.calls(call.create(end, 5, 4));
  v.answer(c, eventResult(event('run_failed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${SPEC9} > failRun; ${GW} errors_test.go TestEncodeRunFailedSetsTheSDKErrorCode`);
}

// 5. Steps the workflow never awaited are recorded before the run ends.
{
  const v = new Vector('orchestrator-unawaited-steps', 'steps a workflow never awaited are recorded before the run completes', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'completed', output: val('[1]') });
  const created = newEvent('step_created', { stepName: STEP, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT) }, ids[0]);
  const [b] = v.calls(call.batch([created], 2, 2));
  v.answer(b, batchResult([event('step_created', created.data, NOW, ids[0])]));
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, 3, 3));
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${SPEC9} > runWorkflowDelivery; ${GW} runtime_test.go TestRunRecordsTheStepsAndTimersItNeverWaitedForAsItEnds`);
}
// A failed write of them does not decide how the run ends.
{
  const v = new Vector('orchestrator-unawaited-steps-refused', 'a run completes though the World failed to record the steps it never awaited', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'completed', output: val('[1]') });
  const created = newEvent('step_created', { stepName: STEP, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT) }, ids[0]);
  const [b] = v.calls(call.batch([created], 2, 2));
  v.answer(b, { err: { code: 'internal', message: 'server down' } });
  v.ofRun('warn', 'Failed to drain pending queue items for completed workflow run', { message: 'server down' });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, 2, 2));
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${SPEC9} > drainPendingQueueItems`);
}

// Another writer's end came first: the World answers with the run it decided.
{
  const v = new Vector('orchestrator-run-ended-otherwise', "a run another writer's end came first for is that writer's to report", deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, 2, 2));
  const answer = eventResult(event('run_completed', end.data, NOW));
  answer.ok.event.run = run({ status: 'cancelled' });
  v.answer(c, answer);
  v.ofRun('info', 'Run reached another terminal state first; not dispatching completion hooks', { status: 'cancelled' });
  v.done({ type: 'ack' }).write(`${SPEC9} > runWorkflowDelivery (run_completed)`);
}

// 6. A finished run is acknowledged without a replay.
{
  const v = new Vector('orchestrator-run-finished', 'an orchestrator of a finished run is acknowledged', deliveryStart());
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run({ status: 'completed' }) }));
  v.ofRun('info', 'Workflow already completed or failed, skipping', { status: 'completed' });
  v.done({ type: 'ack' }).write(`${SPEC9} > runWorkflowDelivery`);
}

// 7. The fence refuses the declarations: another orchestrator wrote first.
{
  const v = new Vector('orchestrator-fence-refused', "an orchestrator whose write the fence refuses waits for its message again", deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('step_created', stepCreatedData(STEP, true), ids[0])], 2, 2));
  v.answer(b, ok({ eventBatch: { results: [err('in_band_superseded', 'in-band count 2 is behind 3')] } }));
  v.done({ type: 'redeliver', after: 1000 }, { exitReason: 'superseded:in-band count 2 is behind 3' }).write(`${SPEC9} > runSpec9Delivery (exit superseded); ${GW} runtime_test.go TestSupersededFlowAsksForItsMessageAgain, TestSupersededFlowReplaysInsteadOfDuplicatingDeclarations, TestConcurrentFlowsOfARunKeepOneWriter`);
}

// 8. A write to a run that expired is acknowledged.
{
  const v = new Vector('orchestrator-run-expired', 'an orchestrator whose run expired under it is acknowledged', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, 2, 2));
  v.answer(c, { err: { code: 'conflict', sentinel: 'run_expired', message: 'run expired' } });
  v.ofRun('info', 'Tried completing workflow run, but run has already finished.', { message: 'run expired' });
  v.done({ type: 'ack' }).write(`${SPEC9} > runWorkflowDelivery (run_completed refused)`);
}


// 9. A replay that diverges once replays again from a fresh read and recovers.
const otherCreated = () => stepCreated(ids[0], T0 + 60, 'refund');
const divergedMessage = `Replay divergence: step event step_created for ${ids[0]} belongs to "refund", but the current step consumer is "${STEP}"`;
{
  const v = new Vector('orchestrator-divergence-recovers', 'a replay that diverges replays again from a fresh read', deliveryStart());
  const bad = otherCreated();
  const held = [runCreated(), runStarted(), bad];
  read(v, {}, held, 3);
  v.replay(activation());
  v.command(schedule(), { type: 'diverged', reason: divergedMessage });
  v.replayed({ type: 'stopped' });
  v.diverged({ eventId: bad.eventId, log: held, message: divergenceMessage(divergedMessage, bad.eventId) });
  // The fresh read finds the log as the workflow declares it.
  read(v, {}, [runCreated(), runStarted(), stepCreated(ids[0])], 3, false);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${SPEC9} > replay recovery (maxRecoveryReplays)`);
}

// 10. Four divergences in a row fail the run with a corrupted event log.
{
  const v = new Vector('orchestrator-corrupted-log', 'a replay that diverges after three recovery replays fails the run', deliveryStart());
  let first = true;
  let bad;
  const prior = [];
  for (let i = 0; i < 4; i++) {
    eventSeq = 10;
    bad = otherCreated();
    const held = [runCreated(), runStarted(), bad];
    read(v, {}, held, 3, first);
    first = false;
    v.replay(activation());
    v.command(schedule(), { type: 'diverged', reason: divergedMessage });
    v.replayed({ type: 'stopped' });
    if (i < MAX_RECOVERY_REPLAYS) v.diverged({ eventId: bad.eventId, log: held, message: divergenceMessage(divergedMessage, bad.eventId), prior: [...prior] });
    prior.push(bad.eventId);
  }
  const cause = new errs.ReplayDivergenceError(divergedMessage, { eventId: bad.eventId });
  const ids4 = [bad.eventId, bad.eventId, bad.eventId, bad.eventId];
  const error = new errs.CorruptedEventLogError(`Workflow replay diverged 4 times after 3 recovery replays; latest divergent event was ${bad.eventId}; divergent event ids: ${ids4.join(', ')}. Last divergence: ${noStack(cause).message}`, { cause });
  // As the SDK's `failRun` logs the failure: the divergence's log fields,
  // then the error's.
  v.log({
    level: 'error',
    message: 'Error while running workflow',
    attributes: {
      errorCode: 'CORRUPTED_EVENT_LOG',
      divergenceEventId: bad.eventId,
      priorDivergenceEventId: bad.eventId,
      divergenceEventIds: ids4,
      divergenceCount: 4,
      maxRecoveryReplays: MAX_RECOVERY_REPLAYS,
      loopIteration: v.passes(),
      deliveryAttempt: v.start.meta.attempt,
      eventLogLength: 3,
      eventLogLastEventId: bad.eventId,
      isRecoveryReplay: true,
      hasHookInput: false,
      hasWaitContinuation: false,
      workflowRunId: RUN_ID,
      errorName: error.name,
      errorMessage: error.message,
      errorStack: noStack(error).stack,
      errorCause: formatErrorCauseChain(error),
    },
  });
  const end = newEvent('run_failed', { error: await runError(error), errorCode: 'CORRUPTED_EVENT_LOG' });
  // The run's failure reports the divergences, as the SDK's failRun does.
  const failure = call.create(end, 3, 3);
  Object.assign(failure.input.options, { replayDivergenceCount: 4, ...reportedDivergenceEventIds(ids4) });
  const [c] = v.calls(failure);
  v.answer(c, eventResult(event('run_failed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${SPEC9} > replay recovery (CorruptedEventLogError); ${GW} runtime_test.go TestReplayDivergenceFailsRunWithoutReachingRunnerCode`);
}

// A message delivered more times than the limit fails the run, in-band,
// before it replays.
{
  const v = new Vector('orchestrator-max-deliveries', 'an orchestrator message delivered more times than the limit fails the run', deliveryStart({ meta: { attempt: 49, deliveryCount: 49 } }));
  read(v, {}, [runCreated(), runStarted()]);
  const end = newEvent('run_failed', { error: await runError(new errs.FatalError('Workflow exceeded maximum queue deliveries (49/48)')), errorCode: 'MAX_DELIVERIES_EXCEEDED' });
  const [c] = v.calls(call.create(end, 2, 2));
  v.answer(c, eventResult(event('run_failed', end.data, NOW)));
  v.maxDeliveries(49, 48).done({ type: 'ack' }).write('@workflow/core 5.13.2 runtime.js > max delivery check; runtime/spec9/delivery.js > writeMaxDeliveriesFailure');
}
{
  const v = new Vector('orchestrator-max-deliveries-limit', 'the delivery limit comes from the limits', deliveryStart({ meta: { attempt: 3, deliveryCount: 3 }, limits: { maxInlineSteps: 0, maxDeliveries: 2 } }));
  read(v, {}, [runCreated(), runStarted()]);
  const end = newEvent('run_failed', { error: await runError(new errs.FatalError('Workflow exceeded maximum queue deliveries (3/2)')), errorCode: 'MAX_DELIVERIES_EXCEEDED' });
  const [c] = v.calls(call.create(end, 2, 2));
  v.answer(c, { err: { code: 'conflict', message: 'in-band position moved', sentinel: 'in_band_superseded' } });
  v.maxDeliveries(3, 2).runLog('warn', 'Max-deliveries failure refused by the in-band fence; retrying via queue redelivery', { attempt: 3 });
  v.done({ type: 'retry', message: `Max-deliveries failure of run "${RUN_ID}" was refused by the in-band fence; redelivering to retry it` }).write('@workflow/core 5.13.2 runtime.js > max delivery check (superseded)');
}

// A run of an earlier spec version past the most deliveries fails as the
// SDK's spec 8 orchestrator fails it: out of band, as a spec 8 event, with
// its key read by the run's ID alone, and without reading the log. The
// spec comes from the message's stamp, else from the run.
const earlierSpecFailure = async (v, attempt, max) => {
  const [k] = v.calls(call.key());
  v.answer(k, ok({ encryptionKey: null }));
  const data = { error: await runError(new errs.FatalError(`Workflow exceeded maximum queue deliveries (${attempt}/${max})`)), errorCode: 'MAX_DELIVERIES_EXCEEDED' };
  const [c] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: { eventType: 'run_failed', data, specVersion: 8 } } });
  v.answer(c, eventResult({ ...event('run_failed', data, NOW), specVersion: 8 }));
  v.maxDeliveries(attempt, max).done({ type: 'ack' });
};
{
  const v = new Vector('orchestrator-max-deliveries-earlier-spec', "a message stamped with an earlier spec version past the most deliveries fails its run as the spec 8 orchestrator does", deliveryStart({ meta: { attempt: 49, deliveryCount: 49 }, message: { runSpecVersion: 8 } }));
  await earlierSpecFailure(v, 49, 48);
  v.write('@workflow/core 5.13.2 runtime.js > max delivery check; runtime/run-spec-routing.js > resolveRunSpec; runtime/spec8/delivery.js > writeMaxDeliveriesFailure');
}
{
  const v = new Vector('orchestrator-max-deliveries-earlier-spec-run', "an unstamped message past the most deliveries whose run is of an earlier spec version fails it as the spec 8 orchestrator does, without handing it on", deliveryStart({ meta: { attempt: 49, deliveryCount: 49 } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run({ specVersion: 8, deploymentId: 'dpl_a' }) }));
  await earlierSpecFailure(v, 49, 48);
  v.write('@workflow/core 5.13.2 runtime.js > max delivery check; runtime/run-spec-routing.js > resolveRunSpec (runs.get); runtime/spec8/delivery.js > writeMaxDeliveriesFailure');
}

// 11. A declaration the replay never reaches is a divergence.
{
  const v = new Vector('orchestrator-unconsumed-event', 'a declaration the replay never reaches diverges', deliveryStart());
  eventSeq = 20;
  const stranded = stepCreated(ids[0]);
  const held = [runCreated(), runStarted(), stranded];
  read(v, {}, held, 3);
  v.replay(activation());
  v.replayed({ type: 'suspended' });
  // The SDK's own replay of a workflow that waits without declaring it.
  v.diverged({ eventId: stranded.eventId, log: held, message: await unconsumedMessage(held) });
  read(v, {}, [runCreated(), runStarted()], 3, false);
  v.replay(activation());
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const create = call.create(end, 2, 3);
  Object.assign(create.input.options, { replayDivergenceCount: 1, ...reportedDivergenceEventIds([stranded.eventId]) });
  const [c] = v.calls(create);
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${SPEC9} > Replay finished without consuming event; ${GW} runtime_test.go TestReplayDivergenceCatchesUnreachedOperations, TestReplayDivergenceCatchesAnOperationASuspendedReplayNeverDeclared`);
}

// 12. A workflow the deployment doesn't have fails the run.
{
  const v = new Vector('orchestrator-not-registered', 'a workflow the deployment does not register fails the run', deliveryStart({ registry: { workflows: [], steps: [] } }));
  read(v, {}, [runCreated(), runStarted()]);
  const error = new errs.WorkflowNotRegisteredError(WORKFLOW);
  v.log(failedLog(error, 'WORKFLOW_NOT_REGISTERED'));
  const end = newEvent('run_failed', { error: await runError(error), errorCode: 'WORKFLOW_NOT_REGISTERED' });
  const [c] = v.calls(call.create(end, 2, 2));
  v.answer(c, eventResult(event('run_failed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${SPEC9} > WorkflowNotRegisteredError; ${GW} runtime_test.go TestRuntimeMarksRunsWithUnknownWorkflowsAsFailed`);
}

// 13. A redelivery queues again the messages of steps that haven't started.
{
  const v = new Vector('orchestrator-resends-steps', "a redelivered orchestrator queues again the messages of steps that haven't started",
    deliveryStart({ meta: { messageId: 'msg_2', attempt: 2, deliveryCount: 2 } }));
  const log = [runCreated(), runStarted(), stepCreated(ids[0], T0 + 60), stepCreated(ids[1], T0 + 60), stepStarted(ids[1], T0 + 70)];
  read(v, {}, log, 4);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.command(schedule(), scheduled(ids[1]));
  v.replayed({ type: 'suspended' });
  queue(v, [stepMessage(ids[0], { resent: true, createdAt: T0 + 60 })]);
  v.done({ type: 'ack' }).write(`${SPEC9} > sendOwedMessages; ${GW} runtime_test.go TestRedeliveredFlowQueuesAStepItFailedToQueue; messages_test.go TestRecoveryDeliveryResendsEveryStepThatRunsFromItsOwnMessage`);
}

// 14. Random values come from the run's seed, in order with its IDs.
{
  const g = generator();
  const first = g.random(3);
  const step = g.stepId();
  const after = g.random(2);
  // crypto.getRandomValues and crypto.randomUUID, as the SDK's sandbox
  // makes them from Math.random.
  const bytes = g.random(4).map((r) => Math.floor(r * 256));
  const hex = '0123456789abcdef';
  const uuidDraws = g.random(31);
  let drawn = 0;
  const uuid = Array.from({ length: 36 }, (_, i) => {
    if ([8, 13, 18, 23].includes(i)) return '-';
    if (i === 14) return '4';
    const r = uuidDraws[drawn++];
    return i === 19 ? hex[8 + Math.floor(r * 4)] : hex[Math.floor(r * 16)];
  }).join('');
  const v = new Vector('orchestrator-random', "random values, bytes, UUIDs and step IDs are drawn from the run's seed in order", deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command({ type: 'random', count: 3 }, { type: 'random', values: first });
  v.command(schedule(), scheduled(step));
  v.command({ type: 'random', count: 2 }, { type: 'random', values: after });
  v.command({ type: 'randomBytes', count: 4 }, { type: 'bytes', bytes: Buffer.from(bytes).toString('base64') });
  v.command({ type: 'uuid' }, { type: 'uuid', uuid });
  v.replayed({ type: 'completed', output: val('[1]') });
  const created = newEvent('step_created', { stepName: STEP, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT) }, step);
  const [b] = v.calls(call.batch([created], 2, 2));
  v.answer(b, batchResult([event('step_created', created.data, NOW, step)]));
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, 3, 3));
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${SPEC9} > createContext (seedrandom, monotonicFactory); ${GW} seed_test.go`);
}

// 15. Step messages go in batches of 16; a refused one retries the delivery.
{
  const g = generator();
  const steps = Array.from({ length: 17 }, () => g.stepId());
  const v = new Vector('orchestrator-queues-in-batches', 'step messages are queued in batches of 16 and a refused one retries the delivery', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  for (const id of steps) v.command(schedule(), scheduled(id));
  v.replayed({ type: 'suspended' });
  declare(v, steps, 2, 2);
  const messages = steps.map((id) => stepMessage(id));
  const [a, b] = v.calls(call.queueBatch(messages.slice(0, 16)), call.queueBatch(messages.slice(16)));
  v.answer(a, ok({ queuedBatch: messages.slice(0, 16).map((_, i) => (i === 3 ? { err: { code: 'internal', message: 'queue is down' } } : { ok: {} })) }));
  v.answer(b, ok({ queuedBatch: [{ ok: {} }] }));
  v.transient('WorkflowWorldError', 'queue is down');
  v.done({ type: 'retry', message: 'queue.queueBatch failed: queue is down', error: { code: 'internal', message: 'queue is down' } }).write(`${SPEC9} > sendOwedMessages; ${GW} messages_test.go TestQueueStepsSendsBatchesAndEndsTheDeliveryWhenAMessageIsRefused`);
}


// The info record of a delivery whose run_started conflicted with an
// earlier start, as the SDK's restartAfterStartConflict logs it.
const START_CONFLICT_RESTART = 'run_started conflicted with an earlier start of the run; continuing in place from a full load';

// The SDK's warnings about a run's log, and what they log: the framing line
// of each warning logged while `fn` runs, with `env` set. The SDK reads its
// events' data as `eventData`.
const { maybeWarnApproachingEventLimit, _resetEventLimitWarningsForTests } = await import(`${SDK}/@workflow/core/dist/runtime/event-limit-warning.js`);
const { maybeWarnRepeatedSteps, _resetRepeatedStepWarningsForTests } = await import(`${SDK}/@workflow/core/dist/runtime/repeated-step-warning.js`);
const { scanRetryExhaustions, maybeWarnRepeatedRetryExhaustion, _resetRetryExhaustionWarningsForTests } = await import(`${SDK}/@workflow/core/dist/runtime/retry-exhaustion-warning.js`);
// Each is a record as the SDK's logger records it with debug logging on:
// its level, text and attributes, under `once` when the delivery reports it
// once per process.
const sdkWarnings = (fn) => {
  const logged = [];
  const { warn, debug } = console;
  const env = process.env.DEBUG;
  // Each vector is a delivery in a fresh process.
  _resetEventLimitWarningsForTests();
  _resetRepeatedStepWarningsForTests();
  _resetRetryExhaustionWarningsForTests();
  process.env.DEBUG = 'workflow:runtime:*';
  console.warn = () => {};
  console.debug = (line, attributes) => {
    const [, level, message] = /^\[workflow:runtime:(\w+)\] (.*)$/s.exec(String(line));
    logged.push({ level, message, ...(attributes ? { attributes } : {}) });
  };
  try { fn(); } finally {
    Object.assign(console, { warn, debug });
    if (env === undefined) delete process.env.DEBUG; else process.env.DEBUG = env;
  }
  return logged;
};
const once = (key, record) => ({ ...record, once: key });
const withEnv = (env, fn) => {
  const saved = Object.fromEntries(Object.keys(env).map((k) => [k, process.env[k]]));
  Object.assign(process.env, env);
  try { return fn(); } finally {
    for (const [k, value] of Object.entries(saved)) { if (value === undefined) delete process.env[k]; else process.env[k] = value; }
  }
};
const sdkEvents = (events) => events.map((e) => ({ ...e, eventData: e.data }));
const eventLimitWarning = (eventCount, limit) => sdkWarnings(() => maybeWarnApproachingEventLimit({ runId: RUN_ID, workflowName: WORKFLOW, eventCount, limit, isQuickJS: false }));

// Waits.
const HOUR = 3_600_000;
const idsOf = (...prefixes) => {
  const rng = seedrandom(`${RUN_ID}:${WORKFLOW}:`);
  const ulid = monotonicFactory(() => rng());
  return prefixes.map((prefix) => `${prefix}_${ulid(CLOCK)}`);
};
const waitCreated = (id, resumeAt, creator, at = T0 + 60) => event('wait_created', { resumeAt, ...(creator ? { creatorMessageId: creator } : {}) }, at, id);
const waitCompleted = (id, resumeAt, at) => event('wait_completed', { resumeAt }, at, id);
const sleep = (until) => ({ type: 'sleep', until });
const waitScheduled = (correlationId) => ({ type: 'waitScheduled', correlationId });
const timer = (id, resumeAt, { hopAt = resumeAt, attempt = 0, key, notBefore = hopAt, now = NOW } = {}) => queueCall(
  { runId: RUN_ID, runSpecVersion: 9, waitContinuation: { correlationId: id, attempt, ...(hopAt < resumeAt ? { resumeAtMs: resumeAt, hopAtMs: hopAt } : {}) } },
  { idempotencyKey: key ?? `wait:${id}:${resumeAt}:${hopAt}${attempt > 0 ? `:a${attempt}` : ''}`, ...timerDelay(id, resumeAt, hopAt, notBefore, now), specVersion: 9 },
);
// A wait timer's delay in whole seconds, as the SDK's `waitTimerMessage`
// rounds it: an intermediate hop's up to at least a second, and the last
// hop's as `waitTimerDelaySeconds` gives it (a rate limit call's one window
// early); none for a timer already due.
function timerDelay(id, resumeAt, hopAt, notBefore, now) {
  if (notBefore <= now) return {};
  if (hopAt < resumeAt) return { delaySeconds: Math.max(1, Math.ceil((hopAt - now) / 1000)) };
  const kind = id.startsWith('rate_') ? 'rate' : id.startsWith('lock_') ? 'lock' : 'wait';
  return { delaySeconds: waitTimer.waitTimerDelaySeconds({ kind, remainingMs: resumeAt - now, windowMs: resumeAt - notBefore }) };
}
const queued = (v, ids) => { for (const id of ids) v.answer(id, ok({ queued: {} })); };
const WAIT_SOURCE = '@workflow/core 5.13.2 workflow/sleep.js, runtime/spec9/delivery.js and runtime/spec9/wait-timer.js';
// `recovered` is the events of the divergences the delivery recovered from,
// which the run's completion reports as the SDK's ReplayRecoveryReporter does.
const completeRun = (v, eventCount, seqInBand, recovered = []) => {
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const create = call.create(end, eventCount, seqInBand);
  if (recovered.length) Object.assign(create.input.options, { replayDivergenceCount: recovered.length, ...reportedDivergenceEventIds(recovered) });
  const [c] = v.calls(create);
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' });
};

// A wait is recorded with its timer queued first.
{
  const [w] = idsOf('wait');
  const resumeAt = NOW + HOUR;
  const v = new Vector('orchestrator-wait-created', "a new wait's timer is queued before the wait is recorded", deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(sleep(resumeAt), waitScheduled(w));
  v.replayed({ type: 'suspended' });
  queued(v, v.calls(timer(w, resumeAt)));
  const created = newEvent('wait_created', { resumeAt, creatorMessageId: MSG }, w);
  const [b] = v.calls(call.batch([created], 2, 2));
  v.answer(b, batchResult([event('wait_created', created.data, NOW, w)]));
  v.parkRead().done({ type: 'ack' }).write(`${WAIT_SOURCE}; ${GW} timers_test.go TestDeliveryArmsTheWaitItCreatesBeforeItCommitsWhenItIsItsChainsEarliest`);
}

// Steps are recorded before waits, and both go out.
{
  const [w, s1] = idsOf('wait', 'step');
  const resumeAt = NOW + HOUR;
  const v = new Vector('orchestrator-wait-and-step', 'a step and a wait declared together are recorded steps first', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(sleep(resumeAt), waitScheduled(w));
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  queued(v, v.calls(timer(w, resumeAt)));
  const events = [newEvent('step_created', stepCreatedData(STEP, true), s1), newEvent('wait_created', { resumeAt, creatorMessageId: MSG }, w)];
  const [b] = v.calls(call.batch(events, 2, 2));
  v.answer(b, batchResult([stepCreated(s1, NOW, STEP, true), event('wait_created', events[1].data, NOW, w)]));
  queue(v, [stepMessage(s1)]);
  v.parkRead().done({ type: 'ack' }).write(`${WAIT_SOURCE}; runtime/spec9/step-wait-creation.js > planStepsAndWaits`);
}

// The timer delivery of a due wait completes it, and the workflow resumes.
{
  const [w] = idsOf('wait');
  const resumeAt = NOW - 1000;
  const v = new Vector('orchestrator-wait-completes', "a due wait is completed before the replay, which fires it",
    deliveryStart({ meta: { messageId: 'msg_timer', attempt: 1, deliveryCount: 1 }, message: { waitContinuation: { correlationId: w, attempt: 0 } } }));
  read(v, {}, [runCreated(), runStarted(), waitCreated(w, resumeAt, MSG)], 3);
  const done = newEvent('wait_completed', { resumeAt }, w);
  const [c] = v.calls(call.create(done, 3, 3));
  v.answer(c, eventResult(waitCompleted(w, resumeAt, NOW)));
  v.replay(activation({ type: 'waitCompleted', at: NOW, correlationId: w }));
  v.command(sleep(NOW + 5), waitScheduled(w));
  completeRun(v, 4, 4);
  v.write(`${WAIT_SOURCE}; ${GW} durable_wait_test.go TestDurableWaitCompletes`);
}

// Completing a wait arms its chain's next wait first.
{
  const [w1, w2] = idsOf('wait', 'wait');
  const v = new Vector('orchestrator-wait-chain', "completing a wait arms the next wait of its chain before the completion lands", deliveryStart());
  const r1 = NOW - 1000, r2 = NOW + HOUR;
  read(v, {}, [runCreated(), runStarted(), waitCreated(w1, r1, 'msg_0'), waitCreated(w2, r2, 'msg_0')], 4);
  queued(v, v.calls(timer(w2, r2)));
  const done = newEvent('wait_completed', { resumeAt: r1 }, w1);
  const [c] = v.calls(call.create(done, 4, 4));
  v.answer(c, eventResult(waitCompleted(w1, r1, NOW)));
  v.replay(activation({ type: 'waitCompleted', at: NOW, correlationId: w1 }));
  v.command(sleep(r1), waitScheduled(w1));
  v.command(sleep(r2), waitScheduled(w2));
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${WAIT_SOURCE} > chainTimersBeforeCompletion; ${GW} timers.go armChainBefore`);
}

// A timer that comes before its wait is due arms the wait again.
{
  const [w] = idsOf('wait');
  const resumeAt = NOW + 2000;
  const v = new Vector('orchestrator-wait-early-timer', 'a timer delivered before its wait is due arms it again under the next attempt',
    deliveryStart({ meta: { messageId: 'msg_timer', attempt: 1, deliveryCount: 1 }, message: { waitContinuation: { correlationId: w, attempt: 0 } } }));
  read(v, {}, [runCreated(), runStarted(), waitCreated(w, resumeAt, MSG)], 3);
  v.replay(activation());
  v.command(sleep(resumeAt), waitScheduled(w));
  v.replayed({ type: 'suspended' });
  queued(v, v.calls(timer(w, resumeAt, { attempt: 1 })));
  v.done({ type: 'ack' }).write(`${WAIT_SOURCE}; ${GW} runtime_test.go TestEarlyTimerDeliveryQueuesItsReplacement, timers_test.go TestTimerDeliveryArmsItsWaitAgainWhenItFellDueAfterTheReplay`);
}

// A wait further than the queue's maximum delay is reached in hops.
{
  const [w] = idsOf('wait');
  const resumeAt = NOW + 3 * HOUR;
  const v = new Vector('orchestrator-wait-hops', "a wait further away than the queue's maximum delay is armed with its first hop",
    deliveryStart({ maxQueueDelayMs: HOUR }));
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(sleep(resumeAt), waitScheduled(w));
  v.replayed({ type: 'suspended' });
  queued(v, v.calls(timer(w, resumeAt, { hopAt: resumeAt - 2 * HOUR })));
  const created = newEvent('wait_created', { resumeAt, creatorMessageId: MSG }, w);
  const [b] = v.calls(call.batch([created], 2, 2));
  v.answer(b, batchResult([event('wait_created', created.data, NOW, w)]));
  v.parkRead().done({ type: 'ack' }).write(`${WAIT_SOURCE} > waitTimerHopAtMs; ${GW} timers_test.go TestHopDeadlineAnchorsHopsOnTheWaitsDeadline`);
}
{
  const [w] = idsOf('wait');
  const resumeAt = NOW + 2 * HOUR;
  const hopAt = NOW;
  const hop = () => deliveryStart({ maxQueueDelayMs: HOUR, meta: { messageId: 'msg_hop', attempt: 1, deliveryCount: 1 }, message: { waitContinuation: { correlationId: w, attempt: 0, resumeAtMs: resumeAt, hopAtMs: hopAt } } });
  const read = (name, title, status) => {
    const v = new Vector(name, title, hop());
    const [get] = v.calls(call.runsGet());
    v.answer(get, ok({ run: run({ status }) }));
    return v;
  };
  const v = read('orchestrator-wait-next-hop', 'the delivery of an intermediate hop reads the run and queues the next hop', 'running');
  v.log({ level: 'debug', message: 'Wait timer hop; sending the next hop', attributes: { workflowRunId: RUN_ID, correlationId: w, delaySeconds: 3600, intermediate: true } });
  queued(v, v.calls(timer(w, resumeAt, { hopAt: hopAt + HOUR })));
  v.done({ type: 'ack' }).write(`${WAIT_SOURCE} > continueWaitHop; ${GW} timers.go continueWaitHop`);
  read('orchestrator-wait-hop-run-ended', 'the delivery of an intermediate hop of a run that ended queues no other', 'completed')
    .done({ type: 'ack' }, { attributes: undefined }).write(`${WAIT_SOURCE} > continueWaitHop`);
}

// A timer hops at the Workflow SDK's 23 h, or the host's
// waitContinuationMaxDelay, on every World, capped by the limit a World
// whose queue reaches less far declares.
const hopVector = (name, title, start, resumeAt, max, source) => {
  const [w] = idsOf('wait');
  const v = new Vector(name, title, deliveryStart(start));
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(sleep(resumeAt), waitScheduled(w));
  v.replayed({ type: 'suspended' });
  const hops = Math.ceil((resumeAt - NOW) / max);
  queued(v, v.calls(timer(w, resumeAt, { hopAt: resumeAt - (hops - 1) * max })));
  const created = newEvent('wait_created', { resumeAt, creatorMessageId: MSG }, w);
  const [b] = v.calls(call.batch([created], 2, 2));
  v.answer(b, batchResult([event('wait_created', created.data, NOW, w)]));
  v.parkRead().done({ type: 'ack' }).write(source);
};
hopVector('orchestrator-wait-hops-sdk', "a wait further away than the SDK's 23 h is armed with its first hop on a World that declares no queue limit",
  {}, NOW + 50 * HOUR, 23 * HOUR,
  `${WAIT_SOURCE} > waitTimerHopAtMs (WAIT_CONTINUATION_MAX_DELAY_SECONDS); ${GW} worlds/local, worlds/postgres, worlds/aws Features`);
hopVector('orchestrator-wait-hops-tuned', "a wait's timer hops at a maximum the host tunes below the World's limit",
  { maxQueueDelayMs: 23 * HOUR, limits: { maxInlineSteps: 0, waitContinuationMaxDelay: 60 * 1000 } }, NOW + 150 * 1000, 60 * 1000,
  `${WAIT_SOURCE} > waitTimerHopAtMs (WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS)`);
hopVector('orchestrator-wait-hops-raised', "a wait's timer hops at a maximum the host raises above 23 h on a World that declares no queue limit",
  { limits: { maxInlineSteps: 0, waitContinuationMaxDelay: 48 * HOUR } }, NOW + 100 * HOUR, 48 * HOUR,
  `${WAIT_SOURCE} > waitTimerHopAtMs (WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS)`);

// A message may complete waits before they are due.
{
  const [w1, w2] = idsOf('wait', 'wait');
  const r1 = NOW + HOUR, r2 = NOW + 2 * HOUR;
  const v = new Vector('orchestrator-wait-woken', 'a message completes the waits it names before they are due, and only those',
    deliveryStart({ meta: { messageId: 'msg_wake' }, message: { completeWaits: [w2] } }));
  read(v, {}, [runCreated(), runStarted(), waitCreated(w1, r1, MSG), waitCreated(w2, r2, MSG)], 4);
  queued(v, v.calls(timer(w1, r1)));
  const done = newEvent('wait_completed', { resumeAt: r2 }, w2);
  const [c] = v.calls(call.create(done, 4, 4));
  v.answer(c, eventResult(waitCompleted(w2, r2, NOW)));
  v.replay(activation({ type: 'waitCompleted', at: NOW, correlationId: w2 }));
  v.command(sleep(r1), waitScheduled(w1));
  v.command(sleep(r2), waitScheduled(w2));
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${WAIT_SOURCE} (completeWaits); ${GW} durable_wait_test.go TestWakeRunCompletesOnlySelectedWaits`);
}

// A wait due when it is created completes in the same delivery.
{
  const [w] = idsOf('wait');
  const v = new Vector('orchestrator-wait-due-at-creation', 'a wait due when it is created completes in the same delivery', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(sleep(NOW), waitScheduled(w));
  v.replayed({ type: 'suspended' });
  const created = newEvent('wait_created', { resumeAt: NOW, creatorMessageId: MSG }, w);
  const [b] = v.calls(call.batch([created], 2, 2));
  v.answer(b, batchResult([event('wait_created', created.data, NOW, w)]));
  const done = newEvent('wait_completed', { resumeAt: NOW }, w);
  const [c] = v.calls(call.create(done, 3, 3));
  v.answer(c, eventResult(waitCompleted(w, NOW, NOW + 1)));
  v.replay(resumed({ type: 'waitCompleted', at: NOW + 1, correlationId: w }));
  completeRun(v, 4, 4);
  v.write(`${WAIT_SOURCE} (dueWaits in the delivery loop)`);
}

// A delivery that may hold a coalesced timer arms near-due waits by its second.
{
  const [w1, w2, w3] = idsOf('wait', 'wait', 'wait');
  const near = NOW + 2000, own = NOW + HOUR, far = NOW + HOUR;
  const v = new Vector('orchestrator-wait-near-due', 'a redelivered orchestrator arms near-due waits of every chain, keyed by its second',
    deliveryStart({ meta: { messageId: MSG, attempt: 2, deliveryCount: 2 } }));
  read(v, {}, [runCreated(), runStarted(), waitCreated(w1, near, 'other'), waitCreated(w2, own, MSG), waitCreated(w3, far, 'other')], 5);
  v.replay(activation());
  v.command(sleep(near), waitScheduled(w1));
  v.command(sleep(own), waitScheduled(w2));
  v.command(sleep(far), waitScheduled(w3));
  v.replayed({ type: 'suspended' });
  const second = Math.floor(NOW / 1000);
  queued(v, v.calls(timer(w1, near, { key: `wait:${w1}:${near}:s${second}` }), timer(w2, own, { key: `wait:${w2}:${own}:s${second}` })));
  v.done({ type: 'ack' }).write(`${WAIT_SOURCE} > nearDueTimerIdempotencyKey; ${GW} timers_test.go TestDeliveryThatMayHoldACoalescedTimerArmsNearDueWaitsByTheSecond`);
}

// A wait_completed for another time than its wait diverges.
{
  const [w] = idsOf('wait');
  const resumeAt = NOW - 1000;
  const v = new Vector('orchestrator-wait-diverges', 'a wait_completed that names another time than its wait diverges', deliveryStart());
  eventSeq = 30;
  const completion = waitCompleted(w, resumeAt + 1, T0 + 70);
  const held = [runCreated(), runStarted(), waitCreated(w, resumeAt, MSG), completion];
  read(v, {}, held, 4);
  v.replay(activation({ type: 'waitCompleted', at: T0 + 70, correlationId: w }));
  const reason = `Replay divergence: wait_completed event for ${w} has resumeAt "${new Date(resumeAt + 1).toISOString()}", but the current wait consumer expects "${new Date(resumeAt).toISOString()}"`;
  v.command(sleep(resumeAt), { type: 'diverged', reason });
  v.replayed({ type: 'stopped' });
  v.diverged({ eventId: completion.eventId, log: held, message: divergenceMessage(reason, completion.eventId) });
  read(v, {}, [runCreated(), runStarted(), waitCreated(w, resumeAt, MSG), waitCompleted(w, resumeAt, T0 + 70)], 4, false);
  v.replay(activation({ type: 'waitCompleted', at: T0 + 70, correlationId: w }));
  v.command(sleep(resumeAt), waitScheduled(w));
  completeRun(v, 4, 4, [completion.eventId]);
  v.write(`${WAIT_SOURCE}; ${GW} durable_wait_test.go TestWaitCompletedForAnotherTimeThanItsWaitDiverges`);
}

// A wait the workflow never awaited is recorded as the run ends.
{
  const [w] = idsOf('wait');
  const v = new Vector('orchestrator-wait-unawaited', 'a wait the workflow never awaited is recorded before the run completes', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(sleep(NOW + HOUR), waitScheduled(w));
  v.replayed({ type: 'completed', output: val('[1]') });
  const created = newEvent('wait_created', { resumeAt: NOW + HOUR }, w);
  const [b] = v.calls(call.batch([created], 2, 2));
  v.answer(b, batchResult([event('wait_created', created.data, NOW, w)]));
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, 3, 3));
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${SPEC9} (terminal drain); ${GW} runtime_test.go TestRunRecordsTheStepsAndTimersItNeverWaitedForAsItEnds`);
}


// Hooks.
const { createSeededNanoid } = await import(`${SDK}/@workflow/core/dist/seeded-nanoid.js`);
// Draws IDs in order from the run's seed: 'hook' draws a hook's ID and token,
// 'hook!' a hook's ID alone (its token is given), anything else a ULID.
const drawsOf = (...kinds) => {
  const rng = seedrandom(`${RUN_ID}:${WORKFLOW}:`);
  const ulid = monotonicFactory(() => rng());
  const nanoid = createSeededNanoid(() => rng());
  return kinds.map((kind) => {
    if (kind === 'hook') { const id = `hook_${ulid(CLOCK)}`; return [id, nanoid()]; }
    if (kind === 'hook!') return `hook_${ulid(CLOCK)}`;
    return `${kind}_${ulid(CLOCK)}`;
  });
};
const HOOK_SOURCE = '@workflow/core 5.13.2 workflow/hook.js, runtime/suspension-hooks.js and runtime/spec9/suspension-handler.js';
const createHook = (fields = {}) => ({ type: 'createHook', webhook: false, force: false, ...fields });
const hookCreated = (hookId, token) => ({ type: 'hookCreated', hookId, token });
const hookCreatedEvent = (id, data, at = T0 + 60) => event('hook_created', { isWebhook: false, ...data }, at, id);
const createdJob = (hookId, at = T0 + 60) => ({ type: 'hookCreated', at, hookId });
const hookReceived = (id, token, payload, at, resumeId) => ({ ...event('hook_received', { payload: b64('devl' + payload), token }, at, id), ...(resumeId ? { resumeId } : {}) });
// Writes one hook event, answered with `answer` (the event the World appended).
const writeHook = (v, e, eventCount, seqInBand, answer) => {
  const [c] = v.calls(call.create(e, eventCount, seqInBand));
  v.answer(c, eventResult(answer ?? event(e.eventType, e.data, NOW, e.correlationId)));
};

// New hooks are recorded one event at a time.
{
  const [[h1, t1], [h2, t2]] = drawsOf('hook', 'hook');
  const meta = '[{"respondWith":1},200]';
  const v = new Vector('orchestrator-hook-created', 'new hooks are recorded one event at a time, a webhook with its metadata', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook(), hookCreated(h1, t1));
  v.command(createHook({ webhook: true, metadata: val(meta) }), hookCreated(h2, t2));
  v.replayed({ type: 'suspended' });
  writeHook(v, newEvent('hook_created', { token: t1, isWebhook: false }, h1), 2, 2);
  writeHook(v, newEvent('hook_created', { token: t2, metadata: b64('devl' + meta), isWebhook: true }, h2), 3, 3);
  v.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE}; workflow/create-hook.js; runtime/seeded-nanoid.js`);
}

// A hook's payloads are activated in log order, a resume once.
{
  const [[h, t]] = drawsOf('hook');
  const v = new Vector('orchestrator-hook-received', "a hook's payloads activate in log order, and a resume recorded twice activates once", deliveryStart());
  read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h, { token: t }), hookReceived(h, t, '[5]', T0 + 70, 'res_1'), hookReceived(h, t, '[5]', T0 + 71, 'res_1'), hookReceived(h, t, '[6]', T0 + 80, 'res_2')], 6);
  v.replay(activation(createdJob(h), { type: 'hookReceived', at: T0 + 70, hookId: h, payload: val('[5]') }, { type: 'hookReceived', at: T0 + 80, hookId: h, payload: val('[6]') }));
  v.command(createHook(), hookCreated(h, t));
  completeRun(v, 6, 6);
  v.write(`${HOOK_SOURCE} (seenResumeIds); ${GW} durable_hook_test.go TestDurableHookResumesAndRecordsDelivery`);
}

// The message of the FatalError the SDK's hook throws for a forced claim
// answered with a hook_conflict that gives no reason: the World does not
// support forcing.
const { createCreateHook } = await import(`${SDK}/@workflow/core/dist/workflow/hook.js`);
const { EventsConsumer } = await import(`${SDK}/@workflow/core/dist/events-consumer.js`);
const { createContext: createSdkContext } = await import(`${SDK}/@workflow/core/dist/vm/index.js`);
const { ReplayPayloadCache } = await import(`${SDK}/@workflow/core/dist/replay-payload-cache.js`);
const sdkForceUnsupported = async (token, conflictingRunId) => {
  const hookId = 'hook_01K11TFZ62YS0YYFDQ3E8B9YCV';
  const conflict = { eventId: 'evnt_0', runId: RUN_ID, eventType: 'hook_conflict', correlationId: hookId, eventData: { token, conflictingRunId }, createdAt: new Date(NOW) };
  const vm = createSdkContext({ seed: 'force', fixedTimestamp: NOW });
  const hook = createCreateHook({
    runId: RUN_ID, encryptionKey: undefined, worldCapabilities: { hookRetention: { active: true }, hookForceClaim: true },
    replayPayloadCache: new ReplayPayloadCache(undefined), globalThis: vm.globalThis,
    eventsConsumer: new EventsConsumer([conflict], { isDeliveryIdle: () => true, onUnconsumedEvent: () => {}, getPromiseQueue: () => Promise.resolve() }),
    invocationsQueue: new Map(), generateUlid: () => hookId.slice('hook_'.length), generateNanoid: () => 'n',
    onWorkflowError: () => {}, promiseQueue: Promise.resolve(), pendingDeliveries: 0, suspensionGeneration: 0,
  })({ token, experimental_force: true });
  const error = await hook.then(() => { throw new Error('the forced hook did not fail'); }, (e) => e);
  if (error.name !== 'FatalError') throw new Error(`the forced hook failed with ${error.name}`);
  return error.message;
};
// The error the SDK's `createHook()` throws for `options` before it
// creates anything, on a World with `capabilities`, as the core's rejection
// with the check's `code` and `fields`.
const sdkHookRejected = async (code, options, fields, capabilities = {}) => {
  const vm = createSdkContext({ seed: 'options', fixedTimestamp: NOW });
  const create = createCreateHook({
    runId: RUN_ID, encryptionKey: undefined, worldCapabilities: capabilities,
    replayPayloadCache: new ReplayPayloadCache(undefined), globalThis: vm.globalThis,
    eventsConsumer: new EventsConsumer([], { isDeliveryIdle: () => true, onUnconsumedEvent: () => {}, getPromiseQueue: () => Promise.resolve() }),
    invocationsQueue: new Map(), generateUlid: () => '01K11TFZ62YS0YYFDQ3E8B9YCV', generateNanoid: () => 'n',
    onWorkflowError: () => {}, promiseQueue: Promise.resolve(), pendingDeliveries: 0, suspensionGeneration: 0,
  });
  let error;
  try { create(options); } catch (e) { error = e; }
  if (!error) throw new Error(`createHook(${JSON.stringify(options)}) did not throw`);
  const name = errs.FatalError.is(error) ? 'FatalError' : error.name;
  return { type: 'rejected', message: error.message, name, code, ...(fields ? { fields } : {}) };
};
const OTHER_RUN = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0OTH';


// A taken token conflicts, and the workflow sees it in the same delivery.
{
  const [h, s] = drawsOf('hook!', 'step');
  const token = 'order-1';
  const v = new Vector('orchestrator-hook-conflict', 'a taken token is answered with a hook_conflict, and the delivery replays again to activate it', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook({ token }), hookCreated(h, token));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  const conflict = event('hook_conflict', { token, conflictingRunId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0OTH' }, NOW, h);
  writeHook(v, newEvent('hook_created', { token, isWebhook: false }, h), 2, 2, conflict);
  // The workflow the SDK holds takes the conflict; its step, declared
  // before it, is written once it yields again.
  v.replay(resumed({ type: 'hookConflict', at: NOW, hookId: h, conflictingRunId: OTHER_RUN, forceUnsupported: await sdkForceUnsupported(token, OTHER_RUN) }));
  v.replayed({ type: 'suspended' });
  declare(v, [s], 3, 3);
  queue(v, [stepMessage(s)]);
  v.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE}; ${SPEC9} (hookConflictCorrelationIds); ${GW} durable_hook_test.go TestDurableHookConflictRecordsTheOwningRun`);
}

// A disposal is recorded before a new hook claims the token again.
{
  const [h1, h2] = drawsOf('hook!', 'hook!');
  const token = 'order-1';
  const v = new Vector('orchestrator-hook-disposed', "a disposed hook's release is recorded before a new hook claims its token", deliveryStart());
  read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h1, { token })], 3);
  v.replay(activation(createdJob(h1)));
  v.command(createHook({ token }), hookCreated(h1, token));
  v.command({ type: 'disposeHook', hookId: h1 }, { type: 'ok' });
  v.command(createHook({ token }), hookCreated(h2, token));
  v.replayed({ type: 'suspended' });
  writeHook(v, newEvent('hook_disposed', { token }, h1), 3, 3);
  writeHook(v, newEvent('hook_created', { token, isWebhook: false }, h2), 4, 4);
  v.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE} > processHookGroup; ${GW} durable_hook_test.go TestSameRunTakeoverPreservesPayloadShapeAndExplicitDisposalStopsBufferedValues`);
}

// A hook that lost its token to a forced claim receives nothing after it.
{
  const [h] = drawsOf('hook!');
  const token = 'order-1';
  const claimedBy = { runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0OTH', hookId: 'hook_01JQ8Z5K3M4N5P6Q7R8S9T0OTH' };
  const v = new Vector('orchestrator-hook-claimed', "a hook whose token a forced claim took activates the loss, and nothing after it", deliveryStart());
  read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h, { token }), event('hook_disposed', { token, forceClaimedBy: claimedBy }, T0 + 70, h), hookReceived(h, token, '[5]', T0 + 80)], 5);
  v.replay(activation(createdJob(h), { type: 'hookClaimed', at: T0 + 70, hookId: h, claimedBy }));
  v.command(createHook({ token }), hookCreated(h, token));
  v.command({ type: 'disposeHook', hookId: h }, { type: 'ok' });
  v.replayed({ type: 'suspended' });
  v.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE} (forceClaimedBy); ${GW} durable_hook_test.go TestDurableHookForceClaimWakesTheDisplacedRun`);
}

// A forced claim wakes the run it took the token from.
{
  const [h1, h2] = drawsOf('hook!', 'hook!');
  const from = { runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0OTH', hookId: 'hook_01JQ8Z5K3M4N5P6Q7R8S9T0OTH', workflowName: 'refund', deploymentId: 'dpl_1', runSpecVersion: 9 };
  const wake = queueCall({ runId: from.runId, runSpecVersion: 9 }, { deploymentId: 'dpl_1', specVersion: 9 }, '__wkf_workflow_refund');
  const v = new Vector('orchestrator-hook-force', 'a forced claim wakes the run it took the token from, and keeps waking it while it writes hooks for a day', deliveryStart({ capabilities: { hookForceClaim: true } }));
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook({ token: 'order-1', force: true }), hookCreated(h1, 'order-1'));
  v.replayed({ type: 'suspended' });
  const created = newEvent('hook_created', { token: 'order-1', isWebhook: false, force: true }, h1);
  writeHook(v, created, 2, 2, event('hook_created', { ...created.data, forceClaimedFrom: from }, NOW, h1));
  queued(v, v.calls(wake));
  v.ofRun('info', 'Hook token force-claimed from another run', { hookId: h1, victimRunId: from.runId, victimWake: 'published' });
  v.parkRead().done({ type: 'ack' });
  v.write(`${HOOK_SOURCE}; runtime/hook-creation.js and runtime/hook-wake.js > publishForceClaimVictimWake; ${GW} durable_hook_test.go TestDurableHookForceClaimWakesTheDisplacedRun`);
  const w = new Vector('orchestrator-hook-force-wake-again', 'an orchestrator that writes hooks wakes again the runs its forced claims of the last day took tokens from', deliveryStart({ capabilities: { hookForceClaim: true } }));
  read(w, {}, [runCreated(), runStarted(), hookCreatedEvent(h1, { token: 'order-1', force: true, forceClaimedFrom: from })], 3);
  w.replay(activation(createdJob(h1)));
  w.command(createHook({ token: 'order-1', force: true }), hookCreated(h1, 'order-1'));
  w.command(createHook({ token: 'order-2' }), hookCreated(h2, 'order-2'));
  w.replayed({ type: 'suspended' });
  queued(w, w.calls(wake));
  writeHook(w, newEvent('hook_created', { token: 'order-2', isWebhook: false }, h2), 3, 3);
  w.ofRun('debug', 'Republished the wake of a force-claimed hook victim', { hookId: h1, victimRunId: from.runId, victimWake: 'published' });
  w.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE}; runtime/hook-wake.js > republishOwedForceClaimVictimWakes`);
}

// A forced claim the World refuses: without a reason the World does not
// support forcing, and the hook fails with the SDK's FatalError; with one
// (a holder that predates forced disposal) it is an ordinary conflict.
for (const [name, reason] of [['orchestrator-hook-force-unsupported', undefined], ['orchestrator-hook-force-refused', 'victim-spec-version']]) {
  const [h] = drawsOf('hook!');
  const token = 'order-1';
  const v = new Vector(name, reason ? 'a forced claim the World refuses with a reason is an ordinary hook conflict' : 'a forced claim the World refuses without a reason fails the hook as the SDK does', deliveryStart({ capabilities: { hookForceClaim: true } }));
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook({ token, force: true }), hookCreated(h, token));
  v.replayed({ type: 'suspended' });
  const conflict = event('hook_conflict', { token, conflictingRunId: OTHER_RUN, ...(reason ? { forceRefusedReason: reason } : {}) }, NOW, h);
  writeHook(v, newEvent('hook_created', { token, isWebhook: false, force: true }, h), 2, 2, conflict);
  v.replay(resumed({ type: 'hookConflict', at: NOW, hookId: h, conflictingRunId: OTHER_RUN, ...(reason ? {} : { forceUnsupported: await sdkForceUnsupported(token, OTHER_RUN) }) }));
  v.replayed({ type: 'suspended' });
  v.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE} (hook_conflict, forceRefusedReason)`);
}

// A hook event for another token diverges.
{
  const [h] = drawsOf('hook!');
  const v = new Vector('orchestrator-hook-diverges', 'a hook event that names another token than the replay diverges', deliveryStart());
  eventSeq = 40;
  const recorded = hookCreatedEvent(h, { token: 'order-1' });
  const held = [runCreated(), runStarted(), recorded];
  read(v, {}, held, 3);
  v.replay(activation(createdJob(h)));
  const reason = `Replay divergence: hook event hook_created for ${h} belongs to token "order-1", but the current hook consumer expects "order-2"`;
  v.command(createHook({ token: 'order-2' }), { type: 'diverged', reason });
  v.replayed({ type: 'stopped' });
  v.diverged({ eventId: recorded.eventId, log: held, message: divergenceMessage(reason, recorded.eventId) });
  read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h, { token: 'order-2' })], 3, false);
  v.replay(activation(createdJob(h)));
  v.command(createHook({ token: 'order-2' }), hookCreated(h, 'order-2'));
  v.replayed({ type: 'suspended' });
  v.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE} (token divergence)`);
}

// Hooks the workflow created as it ended are recorded, without releases.
{
  const [h1, h2] = drawsOf('hook!', 'hook!');
  const v = new Vector('orchestrator-hook-unawaited', 'hooks created as the run ends are recorded before it ends; a release no later hook needs is left to the run end', deliveryStart({ capabilities: { hookRetention: { active: true } } }));
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook({ token: 'order-1' }), hookCreated(h1, 'order-1'));
  v.command({ type: 'disposeHook', hookId: h1 }, { type: 'ok' });
  v.command(createHook({ token: 'order-2', tokenRetentionUntil: NOW + HOUR }), hookCreated(h2, 'order-2'));
  v.command({ type: 'disposeHook', hookId: h2 }, { type: 'ok' });
  v.replayed({ type: 'completed', output: val('[1]') });
  writeHook(v, newEvent('hook_created', { token: 'order-1', isWebhook: false }, h1), 2, 2);
  writeHook(v, newEvent('hook_created', { token: 'order-2', isWebhook: false, tokenRetentionUntil: NOW + HOUR }, h2), 3, 3);
  writeHook(v, newEvent('hook_disposed', { token: 'order-2' }, h2), 4, 4);
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, 5, 5));
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${HOOK_SOURCE} (terminalDrain); ${GW} durable_hook_test.go TestDurableHookRetentionKeepsAndThenReleasesTheToken`);
}

// A hook with the start hook's token opens it.
{
  const startId = `hook_${RUN_ID.slice('wrun_'.length)}`;
  const [h] = drawsOf('hook!', 'hook!').slice(1);
  const v = new Vector('orchestrator-hook-start', "a hook with the start hook's token opens it, and the next hook draws past its ULID", deliveryStart());
  const created = event('run_created', { workflowName: WORKFLOW, input: b64('devl' + INPUT), startHook: { token: 'start-1' } }, T0);
  read(v, {}, [created, runStarted(), hookReceived(startId, 'start-1', '[5]', T0 + 70)], 3);
  v.replay(activation({ type: 'hookReceived', at: T0 + 70, hookId: startId, payload: val('[5]') }));
  v.command(createHook({ token: 'start-1' }), hookCreated(startId, 'start-1'));
  v.command(createHook({ token: 'order-1' }), hookCreated(h, 'order-1'));
  v.replayed({ type: 'suspended' });
  writeHook(v, newEvent('hook_created', { token: 'order-1', isWebhook: false }, h), 3, 3);
  v.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE}; runtime/start-hook-binding.js`);
}

// Options on a hook that opens the start hook are rejected, as createHook() throws.
{
  const v = new Vector('orchestrator-hook-start-options', "a hook that opens the start hook with options only start() can set is rejected", deliveryStart());
  const created = event('run_created', { workflowName: WORKFLOW, input: b64('devl' + INPUT), startHook: { token: 'start-1' } }, T0);
  read(v, {}, [created, runStarted()], 2);
  v.replay(activation());
  const message = "`createHook()` was called with this run's start token and `metadata`, `experimental_force`, but the start Hook was already created by `start()`, so they cannot apply. Set `metadata` and `minRetention` on `start(workflow, args, { hook })` instead; `isWebhook` and `experimental_force` are not available for a start Hook.";
  v.command(createHook({ token: 'start-1', metadata: val('[1]'), force: true }), { type: 'rejected', message, name: 'Error', code: 'start_hook_options', fields: { options: ['metadata', 'experimental_force'] } });
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${HOOK_SOURCE}; workflow/hook.js > startHookOptionsError`);
}


// Inline steps.
const INLINE_SOURCE = '@workflow/core 5.13.2 runtime/spec9/delivery.js (runInlineSteps), runtime/spec9/step-wait-creation.js and runtime/spec9/step-executor.js';
const inlineStart = (fields = {}) => deliveryStart({ limits: {}, ...fields });
const inlineStarted = (id, at = NOW) => createdEvents[id] = event('step_started', { stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT), inline: true }, at, id);
// The host starts the step, and answers once it returns.
let awaitedStep;
const runStep = (id, attempt, startedAt, inline = true) => {
  awaitedStep = id;
  const start = { type: 'startStep', run: runInfo(), stepId: id, stepName: STEP, input: val(STEP_INPUT), attempt, maxAttempts: 3, startedAt, inline };
  startActions.set(id, start);
  return [start];
};
// What the SDK's QuickJS engine logs of its VM's first result, and as the
// workflow ends or the delivery leaves it suspended.
const vmReturned = (v, eventCount, result, pending) => {
  v.log({ level: 'debug', message: 'QuickJS runtime: invoking VM', attributes: { workflowRunId: RUN_ID, workflowId: WORKFLOW, eventCount } });
  v.log({ level: 'debug', message: 'QuickJS runtime: VM returned', attributes: { workflowRunId: RUN_ID, completed: result === 'completed', suspended: result === 'suspended', failed: false, ...(pending === undefined ? {} : { pendingOpsCount: pending }) } });
};
const vmCompleted = (v) => v.info('QuickJS runtime: workflow completed', { workflowRunId: RUN_ID });
const vmSuspended = (v, inlineStepsExecuted, pendingOps) => v.info('QuickJS runtime: workflow suspended', { workflowRunId: RUN_ID, inlineStepsExecuted, pendingSteps: pendingOps.filter((op) => op.type === 'step').length, pendingWaits: pendingOps.filter((op) => op.type === 'wait').length, pendingOps });

const stepOutcome = (v, outcome) => {
  v.stepDone(awaitedStep, outcome);
};
// The host starts steps whose start the batch in flight writes, as turbo
// does, before the orchestrator waits on them.
const startAhead = (v, start) => { v.starting = start; };
// Writes the inline batch of `steps`: inline ones started, the rest created.
const declareInline = (v, steps, eventCount, seqInBand) => {
  const events = steps.map(([id, inline]) => inline
    ? newEvent('step_started', { stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT), inline: true }, id)
    : newEvent('step_created', stepCreatedData(STEP, true), id));
  // Under speculative decisions each names the log's position it was decided
  // from, which the World returns.
  const mark = v.speculative ? { consumedThrough: eventCount } : {};
  events.forEach((e) => Object.assign(e, mark));
  const [b] = v.calls(call.batch(events, eventCount, seqInBand));
  v.answer(b, batchResult(steps.map(([id, inline]) => ({ ...(inline ? inlineStarted(id) : stepCreated(id, NOW, STEP, true)), ...mark }))));
};
const writeOutcome = (v, e, eventCount, seqInBand, options = {}) => {
  const [c] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: e, options: { eventCount, inBand: true, expectedSeqInBand: seqInBand, ...options } } });
  const written = event(e.eventType, e.data, NOW, e.correlationId);
  v.answer(c, eventResult(written));
  return written;
};
// The latency telemetry the SDK's orchestrator records on the outcome of the
// first step of a batch it runs inline (runtime/step-latency.js), from the
// log as the replay that scheduled the batch saw it and the times of the
// feeds: the replay runs from the activation that began it until the
// workflow yields, the batch holding the step's start is sent, and the step
// starts once the batch is written. The core starts no body before its
// start is written, so the start is always its creation's.
const latency = ({ events, clean = true, runStartedAt, replayed = [NOW, NOW], waits = false, hooks = false, retained = false, startSentAt = NOW, codeStartedAt = NOW, attempt = 1, preclaimed = true, turbo = false, optimistic = false }) => {
  const tracking = computeStepLatencyTracking({
    events, invocationStartedClean: clean, runCreatedAtMs: runIdCreatedAt(RUN_ID) ?? run().createdAt,
    runStartedReceivedAtMs: runStartedAt, replayMs: replayed[1] - replayed[0],
    preStepBlockingMs: 0, preStepBlockingBeforeAttrMs: undefined,
    suspensionHasWaits: waits, suspensionCreatedHooks: hooks, turbo, retained,
  });
  return computeStepLatencyEventData({
    tracking, stepCodeStartedAtMs: codeStartedAt, stepStartPostSentAtMs: startSentAt, attempt,
    lazyStepStart: false, optimisticStart: optimistic, preclaimedStart: preclaimed,
  }) ?? {};
};
// Whether a suspension holding `items`, as the SDK's workflow queue holds
// them, has hooks for the latency tracking: its `hookCount`.
const { WorkflowSuspension } = await import(`${SDK}/@workflow/core/dist/global.js`);
const suspensionHooks = (items) => new WorkflowSuspension(new Map(items.map((item, i) => [item.correlationId ?? String(i), item])), globalThis).hookCount > 0;

// A new step runs inline, and the workflow takes its result in the same delivery.
{
  const [s] = idsOf('step');
  const v = new Vector('orchestrator-inline-step', 'a new step runs inline: its first start creates it, and the workflow takes its result in the same delivery', inlineStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, true]], 2, 2);
  v.steps(runStep(s, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[9]'), ...latency({ events: log }) }, s), 3, 3);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
  completeRun(v, 4, 4);
  v.write(`${INLINE_SOURCE}; ${GW} durable_inline_step_test.go TestDurableInlineStepRecordsItsResultInOneAttempt`);
}

// Steps past the limit are queued.
{
  const [s1, s2] = idsOf('step', 'step');
  const v = new Vector('orchestrator-inline-limit', 'steps past the inline limit are created and queued, and the orchestrator runs the rest', inlineStart({ limits: { maxInlineSteps: 1 } }));
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true], [s2, false]], 2, 2);
  // The step starts and the other's message goes out together.
  v.boundary();
  v.turn.actions.push(...runStep(s1, 1, NOW));
  const [q] = v.calls(call.queueBatch([stepMessage(s2)]));
  v.watch();
  v.answer(q, ok({ queuedBatch: [{ ok: {} }] }));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[9]'), ...latency({ events: log }) }, s1), 4, 4);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[9]') }));
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${INLINE_SOURCE} (inlineSlots); ${GW} runtime_test.go TestFlowRunsTheFirstStepsInlineAndQueuesTheRest`);
}

// Inline steps run at the same time, and the workflow replays as each returns.
{
  const [s1, s2] = idsOf('step', 'step');
  const v = new Vector('orchestrator-inline-parallel', 'inline steps run at the same time: the workflow replays as soon as one returns, while the other still runs', inlineStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true], [s2, true]], 2, 2);
  v.steps([...runStep(s1, 1, NOW), ...runStep(s2, 1, NOW)]);
  awaitedStep = s1;
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[1]'), ...latency({ events: log }) }, s1), 4, 4);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  v.replayed({ type: 'suspended' });
  v.steps();
  awaitedStep = s2;
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[2]') }, s2), 5, 5);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s2, output: val('[2]') }));
  completeRun(v, 6, 6);
  v.write(`${INLINE_SOURCE} (runInlineSteps; inline-steps-in-flight.ts in vercel/workflow main)`);
}

// A run that ends while an inline step runs waits for the step before it acknowledges.
{
  const [s1, s2] = idsOf('step', 'step');
  const v = new Vector('orchestrator-inline-race', 'a run that ends while an inline step still runs, as a race loser, waits for the step and records its outcome before the delivery acknowledges', inlineStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true], [s2, true]], 2, 2);
  v.steps([...runStep(s1, 1, NOW), ...runStep(s2, 1, NOW)]);
  awaitedStep = s1;
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[1]'), ...latency({ events: log }) }, s1), 4, 4);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, 5, 5));
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.steps();
  awaitedStep = s2;
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[2]') }, s2), 6, 6);
  v.done({ type: 'ack' });
  v.write(`${INLINE_SOURCE} (drainInline: every running body settles and writes its outcome before the delivery acknowledges); @workflow/world-local events-storage.js (a running step may still finish on a terminal run)`);
}

// A wait that falls due while an inline step runs reaches the workflow.
{
  const [s, w] = idsOf('step', 'wait');
  const resumeAt = NOW + 5000;
  const v = new Vector('orchestrator-inline-timer', 'a wait that falls due while an inline step runs is completed and replayed without waiting for the step', inlineStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.command(sleep(resumeAt), waitScheduled(w));
  v.replayed({ type: 'suspended' });
  queued(v, v.calls(timer(w, resumeAt)));
  const events = [
    newEvent('step_started', { stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT), inline: true }, s),
    newEvent('wait_created', { resumeAt, creatorMessageId: MSG }, w),
  ];
  const [b] = v.calls(call.batch(events, 2, 2));
  v.answer(b, batchResult([inlineStarted(s), event('wait_created', events[1].data, NOW, w)]));
  v.steps(runStep(s, 1, NOW), resumeAt);
  v.woke(resumeAt);
  const [c] = v.calls(call.create(newEvent('wait_completed', { resumeAt }, w), 4, 4));
  v.answer(c, eventResult(waitCompleted(w, resumeAt, resumeAt)));
  v.replay(resumed({ type: 'waitCompleted', at: resumeAt, correlationId: w }));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [e] = v.calls(call.create(end, 5, 5));
  v.answer(e, eventResult(event('run_completed', end.data, resumeAt)));
  v.steps();
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[2]') }, s), 6, 6);
  v.done({ type: 'ack' });
  v.write(`${INLINE_SOURCE} (awaitInlineProgress: armTimers, then wake for a settled body, a due timer or another writer's event)`);
}

// A hook payload another writer records while an inline step runs reaches the workflow.
{
  const [[h, t], s] = drawsOf('hook', 'step');
  const v = new Vector('orchestrator-inline-hook', "a hook payload recorded while an inline step runs is read and replayed without waiting for the step, which the workflow then abandons", inlineStart({ methods: PUSHED }));
  const before = [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })];
  readHeld(v, {}, before, 3);
  v.replay(activation(createdJob(h)));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, true]], 3, 3);
  v.steps(runStep(s, 1, NOW));
  // The World pushes the log with the payload, and the log's tail read
  // again holds what the workflow took, then the payload.
  const grown = [...before, createdEvents[s], hookReceived(h, t, '[5]', NOW + 5)];
  v.pushed(NOW + 10, grown);
  readAfter(v, grown.slice(before.length));
  v.replay(resumed({ type: 'hookReceived', at: NOW + 5, hookId: h, payload: val('[5]') }));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [e] = v.calls(call.create(end, 5, 4));
  v.answer(e, eventResult(event('run_completed', end.data, NOW + 10)));
  v.steps();
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[2]') }, s), 6, 5);
  v.done({ type: 'ack' });
  v.write(`${INLINE_SOURCE} (awaitInlineProgress); inline-step-abort.runtime.test.ts (a hook wins a race against a running inline step)`);
}

// A step the workflow asks to run inline does, past the orchestrator's window.
{
  const [s] = idsOf('step');
  const v = new Vector('orchestrator-inline-always', 'a step declared to run inline does so whatever the limits', inlineStart({ limits: { maxInlineSteps: 0, maxInlineStepsDuration: 1 } }));
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command({ ...schedule(), inline: 'always' }, scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, true]], 2, 2);
  v.steps(runStep(s, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[9]'), ...latency({ events: log }) }, s), 3, 3);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${INLINE_SOURCE} (planStepsAndWaits, inline: 'always')`);
}

// An inline attempt that fails with a retry hands the step to step deliveries.
{
  const [s] = idsOf('step');
  const boom = await stepErrorText(new Error('boom'));
  const v = new Vector('orchestrator-inline-retry', 'an inline attempt that fails with a retry records it and hands the step to a step delivery', inlineStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, true]], 2, 2);
  // The retry records no latency, but the attempt's span carries it.
  v.steps(spanLatency(runStep(s, 1, NOW), latency({ events: log })));
  stepOutcome(v, { type: 'failed', error: val(boom), message: 'boom', fatal: false });
  writeOutcome(v, newEvent('step_retrying', { stepName: STEP, attempt: 1, error: b64('devl' + boom), retryAfter: NOW + 1000, creatorMessageId: MSG }, s), 3, 3);
  const { idempotencyKey, ...retained } = stepOpts(s);
  const handoff = queueCall({ runId: RUN_ID, runSpecVersion: 9, stepId: s, stepName: STEP, stepAttempt: 2, stepCreatedEventId: createdEvents[s].eventId, stepInput: { input: createdEvents[s].data.input }, runContext: runContext(run()) }, { idempotencyKey, ...delayUntil(NOW + 1000), ...retained });
  queued(v, v.calls(handoff));
  // The retry gives the workflow nothing new: it stays blocked, and the
  // delivery ends without activating it.
  v.pass();
  v.done({ type: 'ack' }).write(`${INLINE_SOURCE} (result.type === 'retry'); runtime/spec9/creator-rules.js > withRetryCreator; ${GW} durable_step_test.go TestInlineStepHandsItsRetryOverOnceItIsRecorded`);
}

// A fatal inline failure resolves the step as an error.
{
  const [s] = idsOf('step');
  const declined = await stepErrorText(new errs.FatalError('declined'));
  const v = new Vector('orchestrator-inline-fatal', 'a fatal inline failure is recorded and resolves the step as an error', inlineStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, true]], 2, 2);
  v.steps(runStep(s, 1, NOW));
  stepOutcome(v, { type: 'failed', error: val(declined), message: 'declined', fatal: true });
  writeOutcome(v, newEvent('step_failed', { stepName: STEP, workflowName: WORKFLOW, attempt: 1, error: b64('devl' + declined), ...latency({ events: log }) }, s), 3, 3, { afterStepBody: true });
  v.replay(resumed({ type: 'stepFailed', at: NOW, correlationId: s, error: val(declined) }));
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${INLINE_SOURCE} (isFatal); ${GW} durable_step_test.go TestInlineStepTellsTheWorldItRanAndMarksItsFailure`);
}

// An orchestrator runs again an inline attempt a stopped delivery left.
{
  const [s] = idsOf('step');
  const v = new Vector('orchestrator-inline-open', 'an orchestrator runs the next attempt of an inline step a stopped delivery started', inlineStart());
  read(v, {}, [runCreated(), runStarted(), inlineStarted(s, T0 + 60)], 3);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  v.reran(s, 1);
  writeOutcome(v, newEvent('step_started', { stepName: STEP, attempt: 2 }, s), 3, 3);
  v.steps(runStep(s, 2, T0 + 60));
  v.ahead.add(s);
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[9]') }, s), 4, 4);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
  completeRun(v, 5, 5);
  v.write(`${INLINE_SOURCE} (runnableInline); ${GW} durable_inline_step_test.go TestFlowRunsAgainAnInlineAttemptAStoppedDeliveryLeft`);
}

// A redelivered orchestrator sends again the message of an inline step a retry handed over.
{
  const [s] = idsOf('step');
  const boom = await stepErrorText(new Error('boom'));
  const v = new Vector('orchestrator-inline-resend', "a redelivered orchestrator sends again the message of an inline step its retry handed to step deliveries", inlineStart({ meta: { messageId: MSG, attempt: 2, deliveryCount: 2 } }));
  const retrying = event('step_retrying', { stepName: STEP, attempt: 1, error: b64('devl' + boom), retryAfter: T0 + 1070, creatorMessageId: MSG }, T0 + 70, s);
  read(v, {}, [runCreated(), runStarted(), inlineStarted(s, T0 + 60), retrying], 4);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  queue(v, [{ message: { runId: RUN_ID, runSpecVersion: 9, stepId: s, stepName: STEP, stepAttempt: 2, stepResent: true, stepCreatedEventId: createdEvents[s].eventId, runContext: runContext(run()) }, opts: stepOpts(s) }]);
  v.done({ type: 'ack' }).write(`runtime/spec9/creator-rules.js > stepsToReenqueue`);
}


// Deployment affinity.
const GUARD = '@workflow/core 5.13.2 runtime/deployment-guard.js > guardDeploymentAffinity; runtime/spec9/delivery.js > guardRunDeployment';
const pinned = (fields = {}) => deliveryStart({ deploymentId: 'dpl_b', capabilities: { deploymentAffinity: true }, ...fields });
const mismatchError = (attempts, cause) => runError(new errs.WorkflowDeploymentMismatchError(RUN_ID, 'dpl_a', 'dpl_b', { recoveryAttempts: attempts, ...(cause ? { cause } : {}) }));

// An orchestrator delivered to another deployment is re-routed before it writes.
{
  const v = new Vector('orchestrator-deployment-reroute', "an orchestrator delivered to a deployment other than its run's is queued again on the run's deployment before it writes", pinned());
  read(v, { deploymentId: 'dpl_a', status: 'pending' }, [runCreated()]);
  const [q] = v.calls(queueCall({ runId: RUN_ID, runSpecVersion: 9, deploymentMismatchRetryCount: 1 }, { deploymentId: 'dpl_a', delaySeconds: 1, specVersion: 9 }));
  v.answer(q, ok({ queued: {} }));
  v.affinity('warn', 'Workflow run received by a deployment it is not pinned to; re-routing to its own deployment', 0, { attempt: 1, delaySeconds: 1 });
  v.done({ type: 'ack' }).write(`${GUARD}; ${GW} runtime_test.go TestDeploymentAffinityReroutesDeliveriesToTheRunsDeployment`);
}

// The re-routes are spent.
{
  const v = new Vector('orchestrator-deployment-mismatch', 'an orchestrator still delivered to the wrong deployment after its re-routes fails the run in-band', pinned({ message: { deploymentMismatchRetryCount: 3 } }));
  read(v, { deploymentId: 'dpl_a' }, [runCreated(), runStarted()]);
  v.affinity('error', 'Workflow run kept arriving at a deployment it is not pinned to after re-routing; failing the run', 3);
  const end = newEvent('run_failed', { error: await mismatchError(3), errorCode: 'DEPLOYMENT_MISMATCH' });
  const [c] = v.calls(call.create(end, 2, 2));
  v.answer(c, eventResult(event('run_failed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${GUARD}; ${GW} runtime_test.go TestDeploymentAffinityFailsRunAfterRerouteBudget`);
}

// The run's deployment is gone.
{
  const v = new Vector('orchestrator-deployment-unavailable', "a re-route the queue refuses because the run's deployment is gone fails the run at once", pinned());
  read(v, { deploymentId: 'dpl_a' }, [runCreated(), runStarted()]);
  const [q] = v.calls(queueCall({ runId: RUN_ID, runSpecVersion: 9, deploymentMismatchRetryCount: 1 }, { deploymentId: 'dpl_a', delaySeconds: 1, specVersion: 9 }));
  v.answer(q, { err: { code: 'not_found', message: 'deployment dpl_a not found', sentinel: 'deployment_unavailable' } });
  v.affinity('error', 'Cannot re-route a misrouted workflow run to its own deployment; failing the run', 0, { attempt: 1, errorMessage: 'deployment dpl_a not found' });
  const end = newEvent('run_failed', { error: await mismatchError(0, noStack(new Error('deployment dpl_a not found'))), errorCode: 'DEPLOYMENT_MISMATCH' });
  const [c] = v.calls(call.create(end, 2, 2));
  v.answer(c, eventResult(event('run_failed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${GUARD} (isDeploymentUnavailableError); ${GW} runtime_test.go TestDeploymentAffinityFailsRunWhenDeploymentIsUnavailable`);
}


// The event ceiling.
const MAX_SOURCE = '@workflow/core 5.13.2 runtime/spec9/delivery.js (enforceEventLimit, logStoppedAtEventLimit), runtime/helpers.js > loadWorkflowRunEvents';
const readPages = (v, runFields, pages) => {
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run(runFields) }));
  pages.forEach((page, i) => {
    if (i === 0) {
      const [list, k] = v.calls(call.list(), call.key());
      v.answer(list, ok({ events: eventsPage(page) })).answer(k, ok({ encryptionKey: null }));
    } else {
      const [list] = v.calls({ method: 'events.list', input: { runId: RUN_ID, pagination: { cursor: `p${i}` }, resolveData: 'skip-step-inputs' } });
      v.answer(list, ok({ events: eventsPage(page) }));
    }
  });
};
const maxEventsFailure = async (v, count, limit, lowerBound, eventCount) => {
  const exceeded = new errs.MaxEventsExceededError(count, limit, { eventCountIsLowerBound: lowerBound });
  v.log(failedLog(exceeded, 'MAX_EVENTS_EXCEEDED'));
  const error = await runError(exceeded);
  const end = newEvent('run_failed', { error, errorCode: 'MAX_EVENTS_EXCEEDED' });
  const [c] = v.calls(call.create(end, eventCount, 2));
  v.answer(c, eventResult(event('run_failed', end.data, NOW)));
  v.done({ type: 'ack' });
};
{
  const v = new Vector('orchestrator-max-events', "a run whose log holds as many events as its ceiling fails before it replays; the host's ceiling lowers the World's", deliveryStart({ limits: { maxInlineSteps: 0, maxEvents: 2 } }));
  readPages(v, {}, [{ data: [runCreated(), runStarted()], seqInBand: 2, maxEvents: 100 }]);
  await maxEventsFailure(v, 2, 2, false, 2);
  v.write(`${MAX_SOURCE}; ${GW} sdk_budget_test.go TestSDKMaxEventsExceededNamesTheLimit, budget_test.go TestMaxEventsForTakesTheWorldsLimitTheEnvironmentAndTheOverride`);
}
{
  const v = new Vector('orchestrator-max-events-noop', 'the ceiling does not count noop events', deliveryStart());
  readPages(v, {}, [{ data: [runCreated(), runStarted(), event('noop', undefined, T0 + 60)], seqInBand: 3, maxEvents: 3 }]);
  v.replay(activation());
  // The SDK warns of the two events it counts. A host without the SDK's
  // QuickJS VM gets the warning without its remediation, which suggests it.
  const [warning] = eventLimitWarning(2, 3);
  const message = warning.message.replace(` ${errs.QUICKJS_SNAPSHOT_REMEDIATION}`, '');
  if (message === warning.message) throw new Error('the warning ends with the remediation');
  v.warned(once(`events:${RUN_ID}:0.5`, { ...warning, message }));
  completeRun(v, 3, 3);
  v.write(`${MAX_SOURCE} (countWorkflowEvents)`);
}
{
  const v = new Vector('orchestrator-max-events-stopped', 'a log read stops at the ceiling, and the run fails on what it holds', deliveryStart());
  readPages(v, {}, [{ data: [runCreated(), runStarted()], cursor: 'p1', seqInBand: 2, maxEvents: 2 }]);
  v.ofRun('info', 'Event load stopped at the run event ceiling', { totalEvents: 2, workflowEvents: 2, limit: 2 });
  await maxEventsFailure(v, 2, 2, true, 2);
  v.write(`${MAX_SOURCE}; ${GW} sdk_budget_test.go TestSDKMaxEventsExceededSaysTheCountIsALowerBound`);
}
{
  const v = new Vector('orchestrator-max-events-started', 'the ceiling a run_started write reports applies to the replay that follows', deliveryStart());
  readPages(v, { status: 'pending' }, [{ data: [runCreated()], seqInBand: 1 }]);
  const started = newEvent('run_started', undefined);
  const [c] = v.calls(call.create(started, 1, 1));
  v.answer(c, ok({ event: { event: event('run_started', undefined, NOW), allocated: 1, maxEvents: 2 } }));
  await maxEventsFailure(v, 2, 2, false, 2);
  v.write(`${MAX_SOURCE}; world events.d.ts > EventResult.maxEvents`);
}


// The replay budget.
const BUDGET_SOURCE = '@workflow/core 5.13.2 runtime/replay-budget.js > ReplayBudget, handleReplayBudgetExhausted';
const readLate = (v, at, events) => {
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  const [list, k] = v.calls(call.list(), call.key());
  v.now = at;
  v.answer(list, ok({ events: eventsPage({ data: events, seqInBand: 2 }) })).answer(k, ok({ encryptionKey: null }));
};
{
  const v = new Vector('orchestrator-replay-timeout-retry', 'a delivery that spends its replay budget is delivered again while retries remain', deliveryStart({ meta: { messageId: MSG, attempt: 3, deliveryCount: 3 } }));
  readLate(v, NOW + 240_000, [runCreated(), runStarted()]);
  v.runLog('warn', 'Workflow replay exceeded timeout; retrying delivery', { timeoutMs: 240_000, attempt: 3, maxRetries: 3 });
  v.done({ type: 'retry', message: 'Workflow replay exceeded maximum duration (240s)' });
  v.write(`${BUDGET_SOURCE}; ${GW} runtime_test.go TestFlowThatReplaysPastItsBudgetIsRetriedAndThenFailsItsRun`);
}
{
  const v = new Vector('orchestrator-replay-timeout-fails', 'a delivery that spends its replay budget after its retries fails the run', deliveryStart({ meta: { messageId: MSG, attempt: 4, deliveryCount: 4 } }));
  readLate(v, NOW + 240_000, [runCreated(), runStarted()]);
  const { errorCode, attribution } = describeError(undefined, 'REPLAY_TIMEOUT');
  v.runLog('error', 'Workflow replay exceeded timeout and max retries exceeded. Failing the run', { timeoutMs: 240_000, attempt: 4, maxRetries: 3, errorCode, errorAttribution: attribution });
  const error = await runError(new errs.FatalError(errs.formatErrorMessageWithDetails('Workflow replay exceeded maximum duration (240s) after 4 attempts', { hint: `Replay time grows with the size of the event log. ${errs.QUICKJS_SNAPSHOT_REMEDIATION}`, slug: 'replay-timeout' })));
  const end = newEvent('run_failed', { error, errorCode: 'REPLAY_TIMEOUT' });
  const [c] = v.calls(call.create(end, 2, 2));
  v.answer(c, eventResult(event('run_failed', end.data, v.now)));
  v.done({ type: 'ack' }).write(`${BUDGET_SOURCE}; ${GW} runtime_test.go TestFlowThatReplaysPastItsBudgetIsRetriedAndThenFailsItsRun`);
}
{
  const [s] = idsOf('step');
  const v = new Vector('orchestrator-replay-budget-inline', "inline steps are not charged to the replay budget, and a host's budget below 30 seconds is raised to it", inlineStart({ limits: { replayTimeout: 1000, maxInlineStepsDuration: 600_000 } }));
  const log = [runCreated(), runStarted()];
  readLate(v, NOW + 20_000, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  const telemetry = latency({ events: log, replayed: [v.now, v.now], startSentAt: v.now, codeStartedAt: v.now });
  const started = newEvent('step_started', { stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT), inline: true }, s);
  const [b] = v.calls(call.batch([started], 2, 2));
  v.answer(b, batchResult([inlineStarted(s, v.now)]));
  v.steps(runStep(s, 1, v.now));
  v.now = NOW + 320_000;
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  const done = newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[9]'), ...telemetry }, s);
  const [c] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: done, options: { eventCount: 3, inBand: true, expectedSeqInBand: 3 } } });
  v.answer(c, eventResult(event('step_completed', done.data, v.now, s)));
  v.replay(resumed({ type: 'stepCompleted', at: v.now, correlationId: s, output: val('[9]') }));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [e] = v.calls(call.create(end, 4, 4));
  v.answer(e, eventResult(event('run_completed', end.data, v.now)));
  v.done({ type: 'ack' }).write(`${BUDGET_SOURCE} (pause, resume); runtime/constants.js > getReplayTimeoutMs; ${GW} budget_test.go TestReplayBudgetLeavesOutTheTimeItIsPaused`);
}

// Past the end of the inline window, once no inline step is in flight, the
// delivery hands the run to the next delivery of its message.
{
  const [s] = idsOf('step');
  const v = new Vector('orchestrator-deadline-handoff', 'a delivery past the end of its inline window hands the run to the next delivery once its inline step is done', inlineStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  const telemetry = latency({ events: log, replayed: [v.now, v.now], startSentAt: v.now, codeStartedAt: v.now });
  const started = newEvent('step_started', { stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT), inline: true }, s);
  const [b] = v.calls(call.batch([started], 2, 2));
  v.answer(b, batchResult([inlineStarted(s, v.now)]));
  v.steps(runStep(s, 1, v.now));
  // The step returns after the SDK's two-minute window.
  v.now = NOW + 130_000;
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  const done = writtenAhead(newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[9]'), ...telemetry }, s), v.now);
  const [c] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: done, options: { eventCount: 3, inBand: true, expectedSeqInBand: 3 } } });
  v.answer(c, eventResult(event('step_completed', done.data, v.now, s)));
  // The second pass begins past the window: the SDK's info log, and its
  // exit reason, with the handoff, on the span.
  v.info('Invocation deadline reached, handing the run to the next delivery', { workflowRunId: RUN_ID, loopIteration: 2, elapsedMs: 130_000 });
  v.done({ type: 'redeliver', after: 0 }, { exitReason: 'deadline', handoff: true }).write(`${SPEC9} > Invocation deadline reached, handing the run to the next delivery; runSpec9Delivery (workflow.delivery.exit_reason, workflow.delivery.handoff)`);
}

// A run of an earlier spec.
{
  const v = new Vector('orchestrator-spec-hand-on', "an orchestrator of a run of an earlier spec version is handed, unchanged but for its hint, to that spec's orchestrator", deliveryStart({ message: { runSpecVersion: 9, completeWaits: ['wait_01JQ8Z5K3M00000000000000AA'] } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run({ specVersion: 8, deploymentId: 'dpl_a' }) }));
  const [q] = v.calls(queueCall({ runId: RUN_ID, runSpecVersion: 8, completeWaits: ['wait_01JQ8Z5K3M00000000000000AA'] }, { deploymentId: 'dpl_a', specVersion: 8 }));
  v.answer(q, ok({ queued: {} }));
  v.ofRun('warn', "Delivery reached the orchestrator of another spec version than its run's; handing it on", { runSpecVersion: 8, messageRunSpecVersion: 9 });
  v.done({ type: 'ack' }).write('@workflow/core 5.13.2 runtime/delivery.js > handOffToRunOrchestrator; runtime/spec9/delivery.js');
}


// Attributes.
const attrv = await import(`${SDK}/@workflow/world/dist/attributes-validation.js`);
const ATTR_SOURCE = '@workflow/core 5.13.2 workflow/attribute-dispatcher.js > createSetAttributes, attribute-changes.js > normalizeAttributeChanges; runtime/spec9/suspension-handler.js (attr_set)';
const rejection = (fn) => { try { fn(); } catch (e) { return e.message; } throw new Error('no rejection'); };
// The core's rejection of an attribute change the SDK's validation refuses,
// which the SDK's attribute dispatcher throws as a FatalError. A reserved key
// is refused with its own code, the key and the prefix.
const attrRejected = (message) => ({ type: 'rejected', message, name: 'FatalError', code: 'attributes_invalid' });
const setAttrs = (changes, allow) => ({ type: 'setAttributes', changes, ...(allow ? { allowReservedAttributes: true } : {}) });
const attrData = (changes) => ({ changes, writer: { type: 'workflow' } });
{
  const [a] = idsOf('attr');
  const changes = [{ key: 'phase', value: 'init' }, { key: 'old', value: null }];
  const v = new Vector('orchestrator-attributes', 'an attribute write is recorded in-band, and the delivery replays again so the workflow takes it', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(setAttrs(changes), { type: 'attributesScheduled', attributesId: a });
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('attr_set', attrData(changes), a)], 2, 2));
  v.answer(b, batchResult([event('attr_set', attrData(changes), NOW, a)]));
  v.replay(resumed({ type: 'attributesSet', attributesId: a }));
  completeRun(v, 3, 3);
  v.write(`${ATTR_SOURCE}; runtime/spec9/delivery.js (a step or attribute write drives the next iteration)`);
}
{
  const [s1] = idsOf('step');
  const message = rejection(() => attrv.validateAttributeChanges([{ key: '$agent', value: 'x' }], {}));
  const v = new Vector('orchestrator-attributes-rejected', 'an invalid attribute change is rejected before it draws an ID', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(setAttrs([{ key: '$agent', value: 'x' }]), { ...attrRejected(message), code: 'attribute_key_reserved', fields: { key: '$agent', prefix: '$' } });
  const longKey = 'a'.repeat(31) + '\u{1F600}' + 'b'.repeat(300);
  v.command(setAttrs([{ key: longKey, value: 'x' }]), attrRejected(rejection(() => attrv.validateAttributeChanges([{ key: longKey, value: 'x' }], {}))));
  v.command(setAttrs([{ key: 'a', value: '1' }, { key: 'a', value: null }]), attrRejected(rejection(() => attrv.validateAttributeChanges([{ key: 'a', value: '1' }, { key: 'a', value: null }], {}))));
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  declare(v, [s1], 2, 2);
  queue(v, [stepMessage(s1)]);
  v.parkRead().done({ type: 'ack' }).write(`${ATTR_SOURCE}; world attributes-validation.js > validateAttributeChanges`);
}
{
  const [, s2] = idsOf('attr', 'step');
  const changes = Array.from({ length: 40 }, (_, i) => ({ key: `k${i}`, value: 'v'.repeat(250) }));
  const message = rejection(() => attrv.validateAttributeEventDataSize(attrData(changes)));
  const v = new Vector('orchestrator-attributes-too-large', 'an attribute write past 8192 bytes is rejected after it draws its ID', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  const bytes = Number(/received (\d+) bytes/.exec(message)[1]);
  v.command(setAttrs(changes), { type: 'rejected', message, name: 'FatalError', code: 'attributes_too_large', fields: { bytes, max: 8192 } });
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  declare(v, [s2], 2, 2);
  queue(v, [stepMessage(s2)]);
  v.parkRead().done({ type: 'ack' }).write(`${ATTR_SOURCE}; world attributes-validation.js > validateAttributeEventDataSize`);
}
{
  const [a] = idsOf('attr');
  const v = new Vector('orchestrator-attributes-diverge', 'a recorded attribute write with other changes diverges', deliveryStart());
  eventSeq = 60;
  const recorded = event('attr_set', attrData([{ key: 'phase', value: 'init' }]), T0 + 60, a);
  const held = [runCreated(), runStarted(), recorded];
  read(v, {}, held, 3);
  v.replay(activation({ type: 'attributesSet', attributesId: a }));
  v.command(setAttrs([{ key: 'phase', value: 'done' }]), { type: 'diverged', reason: `Replay divergence: Unexpected attribute event for ${a}` });
  v.replayed({ type: 'stopped' });
  v.diverged({ eventId: recorded.eventId, log: held, message: divergenceMessage(`Replay divergence: Unexpected attribute event for ${a}`, recorded.eventId) });
  read(v, {}, [runCreated(), runStarted(), recorded], 3, false);
  v.replay(activation({ type: 'attributesSet', attributesId: a }));
  v.command(setAttrs([{ key: 'phase', value: 'init' }]), { type: 'attributesScheduled', attributesId: a });
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${ATTR_SOURCE} (ReplayDivergenceError)`);
}
{
  const [a] = idsOf('attr');
  const changes = [{ key: 'phase', value: 'done' }];
  const v = new Vector('orchestrator-attributes-unawaited', 'an attribute write made as the run ends is recorded before the end', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(setAttrs(changes), { type: 'attributesScheduled', attributesId: a });
  v.replayed({ type: 'completed', output: val('[1]') });
  const [b] = v.calls(call.batch([newEvent('attr_set', attrData(changes), a)], 2, 2));
  v.answer(b, batchResult([event('attr_set', attrData(changes), NOW, a)]));
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, 3, 3));
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${ATTR_SOURCE}; runtime/spec9/suspension-handler.js (terminal drain)`);
}

{
  const [a] = idsOf('attr');
  const changes = Array.from({ length: 40 }, (_, i) => ({ key: `k${i}`, value: 'v'.repeat(250) }));
  const v = new Vector('orchestrator-attributes-persisted', 'an oversized attribute write the log already holds still replays', deliveryStart());
  eventSeq = 70;
  read(v, {}, [runCreated(), runStarted(), event('attr_set', attrData(changes), T0 + 60, a)], 3);
  v.replay(activation({ type: 'attributesSet', attributesId: a }));
  v.command(setAttrs(changes), { type: 'attributesScheduled', attributesId: a });
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${ATTR_SOURCE} (persisted)`);
}
{
  const [a] = idsOf('attr');
  const v = new Vector('orchestrator-attributes-diverge-reserved', 'a recorded attribute write that allowed reserved keys diverges from one that does not', deliveryStart());
  eventSeq = 80;
  const reserved = event('attr_set', { ...attrData([{ key: 'phase', value: 'init' }]), allowReservedAttributes: true }, T0 + 60, a);
  const held = [runCreated(), runStarted(), reserved];
  read(v, {}, held, 3);
  v.replay(activation({ type: 'attributesSet', attributesId: a }));
  v.command(setAttrs([{ key: 'phase', value: 'init' }]), { type: 'diverged', reason: `Replay divergence: Unexpected attribute event for ${a}` });
  v.replayed({ type: 'stopped' });
  v.diverged({ eventId: reserved.eventId, log: held, message: divergenceMessage(`Replay divergence: Unexpected attribute event for ${a}`, reserved.eventId) });
  eventSeq = 80;
  read(v, {}, [runCreated(), runStarted(), event('attr_set', { ...attrData([{ key: 'phase', value: 'init' }]), allowReservedAttributes: true }, T0 + 60, a)], 3, false);
  v.replay(activation({ type: 'attributesSet', attributesId: a }));
  v.command(setAttrs([{ key: 'phase', value: 'init' }], true), { type: 'attributesScheduled', attributesId: a });
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${ATTR_SOURCE} (allowReservedAttributes)`);
}


console.log('step ids', ids.slice(0, 2), 'key', stepDispatchIdempotencyKey(ids[0], STEP));

// Fails the run with `error`, as the SDK's failRun writes it.
async function failWith(v, error, eventCount, seqInBand, errorCode = 'USER_ERROR') {
  const end = newEvent('run_failed', { error: await runError(error), errorCode });
  v.log(failedLog(error, errorCode));
  const [c] = v.calls(call.create(end, eventCount, seqInBand));
  v.answer(c, eventResult(event('run_failed', end.data, NOW)));
  v.done({ type: 'ack' });
}
// The SDK's message for an event of `log` no declaration consumes: its
// replay of a workflow that waits without declaring anything.
async function unconsumedMessage(log) {
  const { replayWorkflow } = await import(`${SDK}/@workflow/core/dist/workflow.js`);
  const { ReplayPayloadCache } = await import(`${SDK}/@workflow/core/dist/replay-payload-cache.js`);
  const { dehydrateWorkflowArguments } = await import(`${SDK}/@workflow/core/dist/serialization.js`);
  const workflowCode = 'async function workflow() { await new Promise(() => {}); }\n;globalThis.__private_workflows = new Map(); globalThis.__private_workflows.set("workflow", workflow);';
  const at = new Date(NOW);
  const workflowRun = { runId: RUN_ID, workflowName: 'workflow', status: 'running', input: await dehydrateWorkflowArguments([], RUN_ID, undefined, []), createdAt: at, updatedAt: at, startedAt: at, deploymentId: '', attributes: {} };
  const events = log.map((e) => ({ ...e, createdAt: new Date(e.createdAt) }));
  try {
    await replayWorkflow({ workflowCode, workflowRun, events, encryptionKey: undefined, replayPayloadCache: new ReplayPayloadCache(undefined), worldCapabilities: {} });
  } catch (error) {
    return error.message;
  }
  throw new Error('the replay consumed every event');
}
const worldErr = (code, message, sentinel) => ({ err: { code, message, ...(sentinel ? { sentinel } : {}) } });
const worldError = (message, status) => new errs.WorkflowWorldError(message, { status });
const fatalOf = (message, cause) => { const e = new errs.FatalError(message); e.cause = noStack(cause); return e; };

// 8b. A terminal write another writer beat is acknowledged.
{
  const v = new Vector('orchestrator-run-ended-first', "an orchestrator whose run another writer ended first is acknowledged", deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, 2, 2));
  v.answer(c, err('entity_conflict', 'run is already cancelled'));
  v.ofRun('info', 'Tried completing workflow run, but run has already finished.', { message: 'run is already cancelled' });
  v.done({ type: 'ack' }).write(`${SPEC9} > runWorkflowDelivery (run_completed refused)`);
}

// What the SDK's `runEndedUnderReplay` logs as it acknowledges a run that
// ended under the replay: the status it read, or that the run expired.
const runEndedLog = (read, message) => ({
  level: 'info',
  message: 'Run already finished during replay, skipping',
  attributes: { workflowRunId: RUN_ID, ...(read === 'expired' ? { runExpired: true } : { status: read }), message },
});

// 8c. A run cancelled under the replay: the refused write reads the run again.
{
  const v = new Vector('orchestrator-run-cancelled', 'an orchestrator whose run was cancelled under it reads the run again and is acknowledged', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('step_created', stepCreatedData(STEP, true), ids[0])], 2, 2));
  v.answer(b, ok({ eventBatch: { results: [err('entity_conflict', 'run is cancelled')] } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run({ status: 'cancelled' }) }));
  v.log(runEndedLog('cancelled', 'run is cancelled')).done({ type: 'ack' }).write(`${SPEC9} > runEndedUnderReplay`);
}

// 8d. The run read again has passed its retention.
{
  const v = new Vector('orchestrator-run-ended-expired', 'an orchestrator whose run expired under the replay is acknowledged', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('step_created', stepCreatedData(STEP, true), ids[0])], 2, 2));
  v.answer(b, ok({ eventBatch: { results: [err('run_expired', 'run expired')] } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, err('run_expired', 'run expired'));
  v.log(runEndedLog('expired', 'run expired')).done({ type: 'ack' }).write(`${SPEC9} > runEndedUnderReplay (readRunAgain)`);
}

// 8e. A conflict on a run that has not ended is not the run's end.
{
  const v = new Vector('orchestrator-run-not-ended', 'a write refused on a run that has not ended fails the run with the refusal', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('step_created', stepCreatedData(STEP, true), ids[0])], 2, 2));
  v.answer(b, ok({ eventBatch: { results: [err('entity_conflict', 'step exists')] } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  await failWith(v, new errs.EntityConflictError('step exists'), 2, 2);
  v.write(`${SPEC9} > runEndedUnderReplay, failRun`);
}

// Benchmark: an orchestrator delivery that replays a log of 1,001 events, 333 steps
// awaited one after another, and completes the run.
{
  mkdirSync(`${OUT}/../bench`, { recursive: true });
  const STEPS = 333;
  const g = generator();
  const stepIds = Array.from({ length: STEPS }, () => g.stepId());
  let seq = 0;
  const ev = (eventType, data, createdAt, correlationId) => ({
    runId: RUN_ID, eventId: `evnt_01JQ8Z5K3M${String(++seq).padStart(16, '0')}`,
    eventType, ...(data === undefined ? {} : { data }), ...(correlationId ? { correlationId } : {}), createdAt, specVersion: 9,
  });
  const log = [ev('run_created', { workflowName: WORKFLOW, input: b64('devl' + INPUT) }, T0), ev('run_started', undefined, T0 + 50)];
  const jobs = [];
  stepIds.forEach((id, i) => {
    const at = T0 + 100 + i * 30;
    log.push(ev('step_created', stepCreatedData(), at, id));
    log.push(ev('step_started', { stepName: STEP, attempt: 1 }, at + 10, id));
    log.push(ev('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64(`devl[${i}]`) }, at + 20, id));
    jobs.push({ type: 'stepCompleted', at: at + 20, correlationId: id, output: val(`[${i}]`) });
  });
  const inBand = 2 + 2 * STEPS;
  const v = new Vector('orchestrator-replay', `an orchestrator that replays ${log.length} events and completes its run`, deliveryStart());
  read(v, {}, log, inBand);
  v.replay(activation(...jobs));
  for (const id of stepIds) v.command(schedule(), scheduled(id));
  v.replayed({ type: 'completed', output: val(`[${STEPS}]`) });
  const end = newEvent('run_completed', { output: b64(`devl[${STEPS}]`) });
  const [c] = v.calls(call.create(end, log.length, inBand));
  v.answer(c, eventResult({ ...ev('run_completed', end.data, NOW) }));
  // The SDK warns of the step the run repeated.
  const [repeated] = sdkWarnings(() => maybeWarnRepeatedSteps({ runId: RUN_ID, workflowName: WORKFLOW, events: sdkEvents(log), eventCount: () => log.length }));
  v.warned(once(`repeated:${RUN_ID}:${STEP}:100`, repeated)).done({ type: 'ack' });
  writeFileSync(`${OUT}/../bench/orchestrator-replay.json`, JSON.stringify({ name: v.name, source: `${SPEC9} > runWorkflowDelivery`, kind: 'delivery', ...onHost(v.start), script: v.script }) + '\n');
}

// World errors during the replay: a transient one is retried, any other
// fails the run with it.
{
  const v = new Vector('orchestrator-world-transient', 'a transient World failure during the replay is retried', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('step_created', stepCreatedData(STEP, true), ids[0])], 2, 2));
  v.answer(b, worldErr('internal', 'server down'));
  v.transient('WorkflowWorldError', 'server down');
  v.done({ type: 'retry', message: `${v.sent.get(b).method} failed: server down`, error: worldErr('internal', 'server down').err }).write(`${SPEC9} > replay loop (isRetryableWorldError); classify-error.js > isRetryableWorldError`);
}
{
  const v = new Vector('orchestrator-world-refused', 'a World refusal during the replay that no retry fixes fails the run with it', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('step_created', stepCreatedData(STEP, true), ids[0])], 2, 2));
  v.answer(b, worldErr('invalid_argument', 'bad input'));
  await failWith(v, worldError('bad input', 400), 2, 2);
  v.write(`${SPEC9} > replay loop, failRun; classify-error.js > classifyRunError`);
}
{
  const [w] = idsOf('wait');
  const resumeAt = NOW + 2 * HOUR;
  const refusal = 'workflow/aws: a delivery due more than 1h ahead requires Config.Scheduler';
  const v = new Vector('orchestrator-queue-refused', "a timer the World's queue refuses as due further ahead than it reaches fails the run",
    deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(sleep(resumeAt), waitScheduled(w));
  v.replayed({ type: 'suspended' });
  const [q] = v.calls(timer(w, resumeAt));
  v.answer(q, worldErr('invalid_argument', refusal, 'queue_delay_unsupported'));
  await failWith(v, fatalOf(`queue.queue failed World validation: ${refusal}`, worldError(refusal, 400)), 2, 2);
  v.write(`${GW} worlds/aws Queue (without Config.Scheduler)`);
}
{
  const v = new Vector('orchestrator-run-unreadable', 'a run the World cannot read again after a conflict fails with the conflict', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('step_created', stepCreatedData(STEP, true), ids[0])], 2, 2));
  v.answer(b, ok({ eventBatch: { results: [err('entity_conflict', 'step exists')] } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, worldErr('not_found', 'no such route'));
  await failWith(v, new errs.EntityConflictError('step exists'), 2, 2);
  v.write(`${SPEC9} > runEndedUnderReplay (readRunAgain unreadable)`);
}

// A refused run_started.
{
  const v = new Vector('orchestrator-start-ended', 'a run_started refused because the run ended is acknowledged', deliveryStart());
  read(v, { status: 'pending' }, [runCreated()], 1);
  const [s] = v.calls(call.create(newEvent('run_started'), 1, 1));
  v.answer(s, err('run_expired', 'run expired'));
  v.info('Run already finished during setup, skipping', { workflowRunId: RUN_ID, message: 'run expired' });
  v.done({ type: 'ack' }).write(`${SPEC9} > run_started (RunExpiredError)`);
}
{
  const v = new Vector('orchestrator-start-already-started', 'a run_started refused because another delivery started the run reads the run again', deliveryStart());
  read(v, { status: 'pending' }, [runCreated()], 1);
  const [s] = v.calls(call.create(newEvent('run_started'), 1, 1));
  v.answer(s, err('run_already_started', 'run already started'));
  v.live(START_CONFLICT_RESTART, { workflowRunId: RUN_ID, turbo: false, code: 'RUN_ALREADY_STARTED', deliveryCount: 1 });
  readAgain(v, {}, [runCreated(), runStarted()], 2);
  v.replay(activation());
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }, { exitReason: 'start-conflict-restart' }).write(`${SPEC9} > run_started (isRunAlreadyStartedError, restartInPlace); errors isRunAlreadyStartedError`);
}

// Attribute writes the World refuses.
{
  const [a] = idsOf('attr');
  const changes = [{ key: 'region', value: 'eu' }];
  const v = new Vector('orchestrator-attributes-held', 'an attribute write the World already holds stands', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(setAttrs(changes), { type: 'attributesScheduled', attributesId: a });
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('attr_set', attrData(changes), a)], 2, 2));
  v.answer(b, ok({ eventBatch: { results: [err('entity_conflict', 'attribute event exists')] } }));
  v.ofRun('info', 'Workflow attribute event already exists, continuing', { correlationId: a, message: 'attribute event exists' });
  // The next pass reads the log, which holds the write.
  read(v, {}, [runCreated(), runStarted(), event('attr_set', attrData(changes), T0 + 60, a)], 3, false);
  v.replay(activation({ type: 'attributesSet', attributesId: a }));
  v.command(setAttrs(changes), { type: 'attributesScheduled', attributesId: a });
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${ATTR_SOURCE}; runtime/spec9/suspension-handler.js (attr_set EntityConflictError)`);
}
{
  const [a] = idsOf('attr');
  const changes = [{ key: 'region', value: 'eu' }];
  const v = new Vector('orchestrator-attributes-invalid', 'an attribute write the World finds invalid fails the run', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(setAttrs(changes), { type: 'attributesScheduled', attributesId: a });
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('attr_set', attrData(changes), a)], 2, 2));
  v.answer(b, ok({ eventBatch: { results: [{ err: { code: 'invalid_argument', message: 'too many attributes', name: 'AttributeValidationError' } }] } }));
  const cause = new worldPkg.AttributeValidationError('too many attributes');
  await failWith(v, fatalOf('setAttributes failed World validation: too many attributes', cause), 2, 2);
  v.write(`${ATTR_SOURCE}; runtime/spec9/suspension-handler.js (isWorldValidationFailure)`);
}

// Hook writes the World refuses.
{
  const [[h, t]] = drawsOf('hook');
  const v = new Vector('orchestrator-hook-invalid', 'a hook the World finds invalid fails the run', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook(), hookCreated(h, t));
  v.replayed({ type: 'suspended' });
  const created = newEvent('hook_created', { token: t, isWebhook: false }, h);
  const [c] = v.calls(call.create(created, 2, 2));
  v.answer(c, worldErr('invalid_argument', 'token too long'));
  await failWith(v, fatalOf('createHook failed World validation: token too long', worldError('token too long', 400)), 2, 2);
  v.write(`${HOOK_SOURCE}; runtime/hook-creation.js > createHookEvent (isWorldValidationFailure)`);
}
{
  const [h] = drawsOf('hook!');
  const v = new Vector('orchestrator-hook-held', 'a hook creation the World already holds stands and is still released; a release of a hook the World no longer has is done', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook({ token: 'order-1' }), hookCreated(h, 'order-1'));
  v.command({ type: 'disposeHook', hookId: h }, { type: 'ok' });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(newEvent('hook_created', { token: 'order-1', isWebhook: false }, h), 2, 2));
  v.answer(c, err('entity_conflict', 'hook exists'));
  const [d] = v.calls(call.create(newEvent('hook_disposed', { token: 'order-1' }, h), 2, 2));
  v.answer(d, worldErr('not_found', 'hook not found', 'hook_not_found'));
  v.ofRun('info', 'Hook already exists, continuing', { message: 'hook exists' });
  v.ofRun('info', 'Hook not found for disposal, continuing', { correlationId: h, message: 'hook not found' });
  v.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE}; runtime/hook-creation.js > createHookEvent (EntityConflictError); runtime/suspension-hooks.js > disposeHook (HookNotFoundError)`);
}
{
  const v = new Vector('orchestrator-hook-capabilities', "a forced claim or a token retention the World's capabilities lack is rejected before it draws an ID", deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook({ token: 'order-1', force: true }), await sdkHookRejected('hook_force_unsupported', { token: 'order-1', experimental_force: true }));
  v.command(createHook({ token: 'order-1', tokenRetentionUntil: NOW + HOUR }), await sdkHookRejected('hook_retention_unsupported', { token: 'order-1', minRetention: '1h' }, { option: 'minRetention' }));
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'suspended' });
  declare(v, [ids[0]], 2, 2);
  queue(v, [stepMessage(ids[0])]);
  v.parkRead().done({ type: 'ack' }).write(`workflow/hook.js > createHook (worldCapabilities)`);
}

{
  const [h] = drawsOf('hook!');
  const v = new Vector('orchestrator-hook-run-expired', 'a hook whose creation is refused because the run ended is skipped, its release with it', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook({ token: 'order-1' }), hookCreated(h, 'order-1'));
  v.command({ type: 'disposeHook', hookId: h }, { type: 'ok' });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(newEvent('hook_created', { token: 'order-1', isWebhook: false }, h), 2, 2));
  v.answer(c, err('run_expired', 'run expired'));
  v.ofRun('info', 'Workflow run already completed, skipping hook', { message: 'run expired' });
  v.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE}; runtime/hook-creation.js > createHookEvent (RunExpiredError)`);
}

// A resume carried on the message, as older producers send it.
const { decodeTime } = await import(`${SDK}/ulid/dist/node/index.js`).catch(() => import(`${SDK}/ulid/dist/index.esm.js`));
const HOOK_INPUT_SOURCE = `${SPEC9} > orchestrate (legacy lazy hook resume); @workflow/world 5.13.2 queue.js (HookResumeInputSchema)`;
const RESUME_ID = '01JQ8Z5K9M4N5P6Q7R8S9T0RES';
const resumeInput = (h, t) => ({ resumeId: RESUME_ID, hookId: h, token: t, payload: b64('devl[5]'), payloadDigest: 'd5' });
const resumeEvent = (h, t) => writtenAhead(newEvent('hook_received', { payload: b64('devl[5]'), token: t }, h), decodeTime(RESUME_ID));
const resumeCall = (h, t, eventCount, seqInBand) => {
  const c = call.create(resumeEvent(h, t), eventCount, seqInBand);
  Object.assign(c.input.options, { resumeId: RESUME_ID, resumePayloadDigest: 'd5' });
  return c;
};
{
  const [[h, t]] = drawsOf('hook');
  const v = new Vector('orchestrator-hook-input', "a resume carried on the message is recorded before the replay, at its resume ID's time", deliveryStart({ message: { hookInput: resumeInput(h, t) } }));
  read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })], 3);
  const [c] = v.calls(resumeCall(h, t, 3, 3));
  v.answer(c, eventResult({ ...hookReceived(h, t, '[5]', NOW), resumeId: RESUME_ID }));
  v.replay(activation(createdJob(h), { type: 'hookReceived', at: NOW, hookId: h, payload: val('[5]') }));
  v.command(createHook(), hookCreated(h, t));
  completeRun(v, 4, 4);
  v.write(HOOK_INPUT_SOURCE);
}
{
  const [[h, t]] = drawsOf('hook');
  const v = new Vector('orchestrator-hook-input-held', 'a resume carried on the message that the log holds is not recorded again', deliveryStart({ message: { hookInput: resumeInput(h, t) } }));
  read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h, { token: t }), hookReceived(h, t, '[5]', T0 + 70, RESUME_ID)], 4);
  v.replay(activation(createdJob(h), { type: 'hookReceived', at: T0 + 70, hookId: h, payload: val('[5]') }));
  v.command(createHook(), hookCreated(h, t));
  completeRun(v, 4, 4);
  v.write(HOOK_INPUT_SOURCE);
}
{
  const [[h, t]] = drawsOf('hook');
  const v = new Vector('orchestrator-hook-input-gone', 'a resume carried on the message is recorded once the run starts, and a refusal with hook_not_found ends the delivery', deliveryStart({ message: { hookInput: resumeInput(h, t) } }));
  read(v, { status: 'pending' }, [runCreated()], 1);
  const [s] = v.calls(call.create(newEvent('run_started'), 1, 1));
  v.answer(s, eventResult(runStarted()));
  const [c] = v.calls(resumeCall(h, t, 2, 2));
  v.answer(c, worldErr('not_found', 'hook not found', 'hook_not_found'));
  v.done({ type: 'ack' }).write(`${HOOK_INPUT_SOURCE} (HookNotFoundError)`);
}
for (const [file, sentinel, code] of [['orchestrator-hook-input-expired', 'run_expired', 'conflict']]) {
  const [[h, t]] = drawsOf('hook');
  const v = new Vector(file, `a resume carried on the message whose write is refused with ${sentinel} ends the delivery`, deliveryStart({ message: { hookInput: resumeInput(h, t) } }));
  read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })], 3);
  const [c] = v.calls(resumeCall(h, t, 3, 3));
  v.answer(c, worldErr(code, sentinel.replace('_', ' '), sentinel));
  v.done({ type: 'ack' }).write(`${HOOK_INPUT_SOURCE} (RunExpiredError)`);
}
{
  const [[h, t]] = drawsOf('hook');
  const hookResumeTiming = { resumeRequestedAtMs: NOW - 300, queuePublishRequestedAtMs: NOW - 280, strategy: 'sequential' };
  const v = new Vector('orchestrator-hook-input-reroute', "a re-routed orchestrator carries the resume and its timing on its message", pinned({ message: { hookInput: resumeInput(h, t), hookResumeTiming } }));
  read(v, { deploymentId: 'dpl_a' }, [runCreated(), runStarted()]);
  const [q] = v.calls(queueCall({ runId: RUN_ID, runSpecVersion: 9, deploymentMismatchRetryCount: 1, hookInput: resumeInput(h, t), hookResumeTiming }, { deploymentId: 'dpl_a', delaySeconds: 1, specVersion: 9 }));
  v.answer(q, ok({ queued: {} }));
  v.affinity('warn', 'Workflow run received by a deployment it is not pinned to; re-routing to its own deployment', 0, { attempt: 1, delaySeconds: 1 });
  v.done({ type: 'ack' }).write(`${GUARD} (hookInput)`);
}

// `hook.getConflict()` waits on a hook's creation.
const AWAIT_SOURCE = `workflow/hook.js > getConflict; runtime/hook-creation.js > createHookEvent (hasAwaitedHookCreation); ${SPEC9} > handleOrchestratorSuspension (hookAwaitingConflict)`;
{
  const [[h, t], s] = drawsOf('hook', 'step');
  const v = new Vector('orchestrator-hook-awaited', 'an orchestrator that records a hook creation the workflow waits on replays again to deliver it, before it declares steps', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook(), hookCreated(h, t));
  v.command({ type: 'awaitHookCreation', hookId: h }, { type: 'ok' });
  v.replayed({ type: 'suspended' });
  writeHook(v, newEvent('hook_created', { token: t, isWebhook: false }, h), 2, 2);
  v.replay(resumed(createdJob(h, NOW)));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declare(v, [s], 3, 3);
  queue(v, [stepMessage(s)]);
  v.parkRead().done({ type: 'ack' }).write(AWAIT_SOURCE);
}
{
  const [[h, t]] = drawsOf('hook');
  const v = new Vector('orchestrator-hook-awaited-held', 'an awaited hook creation the World already holds reads the log again and replays', deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook(), hookCreated(h, t));
  v.command({ type: 'awaitHookCreation', hookId: h }, { type: 'ok' });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(newEvent('hook_created', { token: t, isWebhook: false }, h), 2, 2));
  v.answer(c, worldErr('conflict', 'hook exists', 'entity_conflict'));
  v.ofRun('info', 'Hook already exists, continuing', { message: 'hook exists' });
  read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })], 3, false);
  v.replay(activation(createdJob(h)));
  v.command(createHook(), hookCreated(h, t));
  v.command({ type: 'awaitHookCreation', hookId: h }, { type: 'ok' });
  completeRun(v, 3, 3);
  v.write(`${AWAIT_SOURCE} (EntityConflictError)`);
}

// A step message carries its run's identity, from the run the World answers
// the run's start with.
{
  const [s] = idsOf('step');
  const attributes = { $rootRunId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0ROOT' };
  const v = new Vector('orchestrator-step-run-context', "a step message carries its run's identity, as the run's start returned it", deliveryStart());
  read(v, { status: 'pending', attributes }, [runCreated()], 1);
  const [c] = v.calls(call.create(newEvent('run_started'), 1, 1));
  v.answer(c, ok({ event: { event: runStarted(), allocated: 1, run: run({ attributes, startedAt: NOW }) } }));
  runStartedAt = NOW;
  rootRunId = attributes.$rootRunId;
  v.replay(activation());
  runStartedAt = T0 + 50;
  rootRunId = RUN_ID;
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declare(v, [s], 2, 2);
  queue(v, [stepMessage(s, { runFields: { attributes, startedAt: NOW } })]);
  v.parkRead().done({ type: 'ack' }).write(`runtime/spec9/step-message.js > stepDispatchMessage; runtime/helpers.js > runDispatchContext; ${SPEC9} (started.run ?? run)`);
}

// A recovery sends again the message of a background step whose attempt died,
// carrying its next attempt and not its creation time.
{
  const [s] = idsOf('step');
  const v = new Vector('orchestrator-recovery-started-step', 'a recovery orchestrator sends again the message of a started step with its next attempt and without its creation time', deliveryStart({ message: { recovery: true } }));
  read(v, {}, [runCreated(), runStarted(), stepCreated(s, T0 + 60), stepStarted(s, T0 + 70)], 4);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  queue(v, [{ message: { runId: RUN_ID, runSpecVersion: 9, stepId: s, stepName: STEP, stepAttempt: 2, stepResent: true, stepCreatedEventId: createdEvents[s].eventId, runContext: runContext(run()) }, opts: stepOpts(s) }]);
  v.done({ type: 'ack' }).write(`runtime/spec9/creator-rules.js > stepsToReenqueue; runtime/spec9/log-state.js > stepCreatedAtField`);
}

// A run another workflow started tells its parent it ended, through the
// parent's child-run completion hook: the core reads the hook by its token,
// records the payload on the parent's run (sealed to the run's public key,
// or encrypted with its key) and queues the parent's wake, naming the
// recorded event and the resume's timing as the SDK's resumeHook does. A
// hook gone ends
// the notice, a conflict is tried again after 250 ms, 1 s, 3 s and 6 s, and
// a failure never fails the delivery: the host logs it.
{
  const devalue = await import(`${SDK}/devalue/src/index.js`);
  const { childRunCompletionToken, CHILD_RUN_COMPLETION_CONTEXT_KEY } = await import(`${SDK}/@workflow/core/dist/runtime/child-run-completion.js`);
  const PARENT = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9PARNT';
  const PARENT_WORKFLOW = 'checkout';
  const HOOK = 'hook_01JQ8Z5K3M4N5P6Q7R8S9PARNT';
  const TOKEN = childRunCompletionToken(PARENT);
  const SOURCE = 'runtime/after-terminal-write.js > afterRunCompleted, afterRunFailed; runtime/child-run-completion-notify.js > notifyParentOfRunCompletion; runtime/resume-hook.js > resumeHook';
  const hook = { runId: PARENT, hookId: HOOK, token: TOKEN, resumeContext: { deploymentId: 'dpl_1', workflowName: PARENT_WORKFLOW, runSpecVersion: 9 }, isSystem: true, specVersion: 9, createdAt: T0 };
  const getHook = { method: 'hooks.getByToken', input: { token: TOKEN, resolveData: 'none' } };
  const getKey = { method: 'runs.getEncryptionKey', input: { runId: PARENT, deploymentId: 'dpl_1' } };
  // The payload of an unencrypted run of spec 9, under 1 KiB: not compressed.
  const received = (status) => ({ method: 'events.create', input: { runId: PARENT, event: { eventType: 'hook_received', data: { payload: b64('devl' + devalue.stringify({ runId: RUN_ID, status })), workflowName: PARENT_WORKFLOW, token: TOKEN }, correlationId: HOOK, specVersion: 9 }, options: {} } });
  const WAKE_EVENT = 'evnt_00000000000000000000000004';
  // The wake the SDK's resumeHook queues once its hook_received is
  // recorded, from the SDK's own code on a World answering as the vectors
  // do, at the vectors' time.
  const { resumeHookOnWorld } = await import(`${SDK}/@workflow/core/dist/runtime/resume-hook.js`);
  // The params the SDK's resumeHook reads a hook's run with.
  let runRead;
  const sdkWake = async (status, answered = hook, parentRun) => {
    let wake;
    const world = {
      hooks: { getByToken: async () => answered },
      runs: { get: async (_runId, params) => ((runRead = params), parentRun) },
      getEncryptionKeyForRun: async () => undefined,
      events: { create: async () => ({ event: { eventId: WAKE_EVENT } }) },
      queue: async (queueName, message, opts) => {
        wake = { queueName, message, opts };
        return { messageId: 'msg_1' };
      },
    };
    const now = Date.now;
    Date.now = () => NOW;
    try {
      await resumeHookOnWorld(world, TOKEN, { runId: RUN_ID, status });
    } finally {
      Date.now = now;
    }
    // The World has no deployment affinity, so the core leaves the
    // deployment out of the queue's options.
    const { deploymentId: _, ...opts } = wake.opts;
    return queueCall(JSON.parse(JSON.stringify(wake.message)), opts, wake.queueName);
  };
  const wakes = { completed: await sdkWake('completed'), failed: await sdkWake('failed') };
  // A hook without a resume context, whose run the resume reads instead.
  const { resumeContext: _, ...bareHook } = hook;
  const parentRun = {
    runId: PARENT, workflowName: PARENT_WORKFLOW, status: 'running', specVersion: 9, deploymentId: 'dpl_1', createdAt: T0, updatedAt: T0,
    executionContext: { workflowCoreVersion: '5.13.2', nodeVersion: '24.0.0', traceCarrier: { traceparent: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01' } },
  };
  const bareWake = await sdkWake('completed', bareHook, parentRun);
  // What the SDK's resumeHook does when the World refuses its hook_received
  // because the hook is gone: it fails with HookNotFoundError, which ends
  // the notice, and queues nothing.
  const goneOnWrite = async () => {
    let queued = false;
    const world = {
      hooks: { getByToken: async () => hook },
      getEncryptionKeyForRun: async () => undefined,
      events: { create: async () => { throw new errs.HookNotFoundError(TOKEN); } },
      queue: async () => { queued = true; return { messageId: 'msg_1' }; },
    };
    const error = await resumeHookOnWorld(world, TOKEN, { runId: RUN_ID, status: 'completed' }).then(() => undefined, (e) => e);
    if (!errs.HookNotFoundError.is(error) || queued) throw new Error('the SDK resumed a hook gone on its write');
  };
  await goneOnWrite();
  const notify = (v, status) => {
    const [g] = v.calls(getHook);
    v.answer(g, ok({ hook }));
    const [k] = v.calls(getKey);
    v.answer(k, ok({ encryptionKey: null }));
    const [c] = v.calls(received(status));
    v.answer(c, eventResult({ runId: PARENT, eventId: WAKE_EVENT, eventType: 'hook_received', data: received(status).input.event.data, correlationId: HOOK, createdAt: NOW, specVersion: 9 }));
    const [q] = v.calls(wakes[status]);
    v.answer(q, ok({ queued: {} }));
  };
  const ending = (v, status) => {
    read(v, { executionContext: { [CHILD_RUN_COMPLETION_CONTEXT_KEY]: PARENT } }, [runCreated(), runStarted()]);
    v.replay(activation());
  };
  {
    const v = new Vector('orchestrator-child-run-completes', 'a run another workflow started tells its parent it completed', deliveryStart());
    ending(v);
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 2, 2));
    v.answer(c, eventResult(event('run_completed', end.data, NOW)));
    notify(v, 'completed');
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('orchestrator-child-run-fails', 'a run another workflow started tells its parent it failed', deliveryStart());
    ending(v);
    const thrown = await stepErrorText(new Error('order failed'));
    v.replayed({ type: 'failed', error: val(thrown) });
    const end = newEvent('run_failed', { error: b64('devl' + thrown), errorCode: 'USER_ERROR' });
    const [c] = v.calls(call.create(end, 2, 2));
    v.answer(c, eventResult(event('run_failed', end.data, NOW)));
    notify(v, 'failed');
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('orchestrator-child-run-notice-reads-run', "a parent's hook without a resume context has its run read, whose trace context its wake carries", deliveryStart());
    ending(v);
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 2, 2));
    v.answer(c, eventResult(event('run_completed', end.data, NOW)));
    const [g] = v.calls(getHook);
    v.answer(g, ok({ hook: bareHook }));
    const [r] = v.calls({ method: 'runs.get', input: { runId: PARENT, ...runRead } });
    v.answer(r, ok({ run: parentRun }));
    const [k] = v.calls(getKey);
    v.answer(k, ok({ encryptionKey: null }));
    const [h] = v.calls(received('completed'));
    v.answer(h, eventResult({ runId: PARENT, eventId: WAKE_EVENT, eventType: 'hook_received', data: received('completed').input.event.data, correlationId: HOOK, createdAt: NOW, specVersion: 9 }));
    const [q] = v.calls(bareWake);
    v.answer(q, ok({ queued: {} }));
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('orchestrator-child-run-notice-ended-parent', "a parent's hook without a resume context, whose run ended, is not resumed", deliveryStart());
    ending(v);
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 2, 2));
    v.answer(c, eventResult(event('run_completed', end.data, NOW)));
    const [g] = v.calls(getHook);
    v.answer(g, ok({ hook: bareHook }));
    const [r] = v.calls({ method: 'runs.get', input: { runId: PARENT, ...runRead } });
    v.answer(r, ok({ run: { ...parentRun, status: 'completed', completedAt: NOW } }));
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('orchestrator-child-run-notice-retried', "a conflict on the parent's hook is tried again after 250 ms, and a hook gone ends the notice", deliveryStart());
    ending(v);
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 2, 2));
    v.answer(c, eventResult(event('run_completed', end.data, NOW)));
    const [g] = v.calls(getHook);
    v.answer(g, err('entity_conflict', 'the hook is being written'));
    const retry = { id: ++v.id, at: NOW + 250 };
    v.turn.actions.push({ type: 'timer', ...retry });
    v.now = NOW + 250;
    v.feed({ type: 'fired', id: retry.id });
    const [again] = v.calls(getHook);
    v.answer(again, { err: { code: 'not_found', sentinel: 'hook_not_found', message: 'Hook not found' } });
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('orchestrator-child-run-notice-hook-gone', "a parent's hook gone when its hook_received is written ends the notice without a wake", deliveryStart());
    ending(v);
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 2, 2));
    v.answer(c, eventResult(event('run_completed', end.data, NOW)));
    const [g] = v.calls(getHook);
    v.answer(g, ok({ hook }));
    const [k] = v.calls(getKey);
    v.answer(k, ok({ encryptionKey: null }));
    const [h] = v.calls(received('completed'));
    v.answer(h, { err: { code: 'not_found', sentinel: 'hook_not_found', message: 'Hook not found' } });
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('orchestrator-child-run-notice-fails', "a parent's hook that cannot be resumed is logged, and the delivery still succeeds", deliveryStart());
    ending(v);
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 2, 2));
    v.answer(c, eventResult(event('run_completed', end.data, NOW)));
    const [g] = v.calls(getHook);
    v.answer(g, { err: { code: 'invalid_argument', message: 'bad token' } });
    v.log({ level: 'error', message: "Failed to resume the parent workflow's child-run completion hook. A parent waiting on this run notices it finished at its next safety-net check.", attributes: { workflowRunId: RUN_ID, parentRunId: PARENT, status: 'completed', error: 'bad token' } });
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('orchestrator-child-run-ended-first', 'a run whose end another writer recorded leaves its parent to that writer', deliveryStart());
    ending(v);
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 2, 2));
    v.answer(c, { err: { code: 'conflict', sentinel: 'run_expired', message: 'run expired' } });
    v.ofRun('info', 'Tried completing workflow run, but run has already finished.', { message: 'run expired' });
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('orchestrator-child-run-no-parent', 'a run with an empty parent in its execution context notifies nobody', deliveryStart());
    read(v, { executionContext: { [CHILD_RUN_COMPLETION_CONTEXT_KEY]: '' } }, [runCreated(), runStarted()]);
    v.replay(activation());
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 2, 2));
    v.answer(c, eventResult(event('run_completed', end.data, NOW)));
    v.done({ type: 'ack' }).write('runtime/child-run-completion-notify.js > completionParentRunId');
  }
}

// A step result the SDK's orchestrator consumed running ahead, marked with
// consumedThrough, comes before a result another writer committed below it.
{
  const slotId = (slot) => `evnt_${String(slot).padStart(26, '0')}`;
  const log = [runCreated(), runStarted(), stepCreated(ids[0]), stepCreated(ids[1]), stepCompleted(ids[0], '[1]', T0 + 80), stepCompleted(ids[1], '[2]', T0 + 90)]
    .map((e, i) => ({ ...e, eventId: slotId(i + 1) }));
  log[5].consumedThrough = 4;
  const v = new Vector('orchestrator-consumed-through', 'a replay consumes the events marked with consumedThrough before those committed below them after the mark', deliveryStart());
  read(v, {}, log, 6);
  v.replay(activation(
    { type: 'stepCompleted', at: T0 + 90, correlationId: ids[1], output: val('[2]') },
    { type: 'stepCompleted', at: T0 + 80, correlationId: ids[0], output: val('[1]') },
  ));
  v.command(schedule(), scheduled(ids[0]));
  v.command(schedule(), scheduled(ids[1]));
  v.replayed({ type: 'completed', output: val('[3]') });
  const end = newEvent('run_completed', { output: b64('devl[3]') });
  const [c] = v.calls(call.create(end, 6, 6));
  v.answer(c, eventResult({ ...event('run_completed', end.data, NOW), eventId: slotId(7) }));
  v.done({ type: 'ack' }).write('runtime/spec9/consumption-order.js > consumptionOrder');
}

// An attribute write of step code is in the log, but not the workflow's to
// replay.
{
  const log = [runCreated(), runStarted(), stepCreated(ids[0]), stepStarted(ids[0], T0 + 70),
    event('attr_set', { changes: [{ key: 'region', value: 'eu' }], writer: { type: 'step', stepId: ids[0], attempt: 1 } }, T0 + 75),
    stepCompleted(ids[0], '[42]', T0 + 80)];
  const v = new Vector('orchestrator-step-attributes', "a replay passes over the attribute writes of step code", deliveryStart());
  read(v, {}, log, 5);
  v.replay(activation({ type: 'stepCompleted', at: T0 + 80, correlationId: ids[0], output: val('[42]') }));
  v.command(schedule(), scheduled(ids[0]));
  v.replayed({ type: 'completed', output: val('[42]') });
  const end = newEvent('run_completed', { output: b64('devl[42]') });
  const [c] = v.calls(call.create(end, 6, 5));
  v.answer(c, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write('workflow.js (attr_set of a step writer is consumed); runtime/quickjs-runtime.js > checkReplayClaim');
}

// Rate limit and lock calls (spec 10 and 11).
const LOCK_SOURCE = '@workflow/core 5.13.2 workflow/rate-limit.js, workflow/lock.js, runtime/spec9/suspension-handler.js and runtime/spec9/delivery.js';
const callEvent = (eventType, data, correlationId, specVersion) => ({ ...newEvent(eventType, data, correlationId), specVersion });
const rateCall = { type: 'rateLimit', key: 'api', limit: 5, periodMs: 60_000, expiresAt: NOW + HOUR };
const rateData = { key: 'api', limit: 5, periodMs: 60_000, expiresAt: NOW + HOUR, creatorMessageId: MSG };
const lockCall = { type: 'lock', key: 'db', concurrency: 1, leaseTtlMs: HOUR };
const lockData = { key: 'db', concurrency: 1, leaseTtlMs: HOUR, creatorMessageId: MSG };
const R11 = { specVersion: 11 };
const slotOf = (slot) => `evnt_${String(slot).padStart(26, '0')}`;

// A hook created alone asks for the log after the cursor in hand: the answer
// holds its creation and what landed before it, and the read before parking
// starts after both.
{
  const [[h, t]] = drawsOf('hook');
  const v = new Vector('orchestrator-hook-since-cursor', "a hook created alone asks for the log after the cursor in hand, and the log's next read starts after the answer's events", deliveryStart());
  readHeld(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createHook(), hookCreated(h, t));
  v.replayed({ type: 'suspended' });
  const create = call.create(newEvent('hook_created', { token: t, isWebhook: false }, h), 2, 2);
  create.input.options.sinceCursor = 'c1';
  const [c] = v.calls(create);
  const created = { ...hookCreatedEvent(h, { token: t }, NOW), eventId: slotOf(3) };
  v.answer(c, ok({ event: { event: created, events: [created], cursor: 'c2' } }));
  readAfter(v, [], 'c2');
  v.done({ type: 'ack' }).write(`${HOOK_SOURCE} (hookDeltaCursor)`);
}

const slotted = (log) => log.map((e, i) => ({ ...e, eventId: slotOf(i + 1) }));

// A rate limit call the World lets through at once replays as acquired.
{
  const [r] = idsOf('rate');
  const v = new Vector('orchestrator-rate-acquired', 'a rate limit call the World lets through at once is replayed again as acquired', deliveryStart());
  read(v, R11, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(rateCall, { type: 'rateScheduled', rateId: r });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(callEvent('rate_created', rateData, r, 10), 2, 2));
  v.answer(c, eventResult(event('rate_acquired', { key: 'api', limit: 5, periodMs: 60_000, expiresAt: NOW + HOUR }, NOW, r)));
  v.replay(resumed({ type: 'rateAcquired', at: NOW, rateId: r }));
  completeRun(v, 3, 3);
  v.write(LOCK_SOURCE);
}

// A rate limit call that waits for its slot arms a timer for it.
{
  const [r] = idsOf('rate');
  const acquireAt = NOW + 30_000;
  const v = new Vector('orchestrator-rate-waits', 'a rate limit call whose slot is further than the wait window arms a timer one window before it', deliveryStart());
  read(v, R11, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(rateCall, { type: 'rateScheduled', rateId: r });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(callEvent('rate_created', rateData, r, 10), 2, 2));
  v.answer(c, eventResult(event('rate_created', { ...rateData, acquireAt }, NOW, r)));
  v.parkRead();
  queued(v, v.calls(timer(r, acquireAt, { notBefore: acquireAt - 5_000 })));
  v.done({ type: 'ack' }).write(`${LOCK_SOURCE}; runtime/spec9/wait-timer.js > waitTimerDelaySeconds`);
}

// The timer of a waiting rate limit call claims its slot.
{
  const [r] = idsOf('rate');
  const acquireAt = NOW - 1000;
  const created = event('rate_created', { ...rateData, acquireAt }, T0 + 60, r);
  const v = new Vector('orchestrator-rate-claimed', "a due rate limit call's slot is claimed before the replay",
    deliveryStart({ meta: { messageId: 'msg_timer', attempt: 1, deliveryCount: 1 }, message: { waitContinuation: { correlationId: r, attempt: 0 } } }));
  read(v, R11, slotted([runCreated(), runStarted(), created]), 3);
  const [c] = v.calls(call.create(callEvent('rate_acquired', { createdSlot: 3 }, r, 10), 3, 3));
  v.answer(c, eventResult(event('rate_acquired', { createdSlot: 3 }, NOW, r)));
  v.replay(activation({ type: 'rateAcquired', at: NOW, rateId: r }));
  v.command(rateCall, { type: 'rateScheduled', rateId: r });
  completeRun(v, 4, 4);
  v.write(`${LOCK_SOURCE} > acquireRate`);
}

// A rate limit call the World fails replays as failed.
{
  const [r] = idsOf('rate');
  const v = new Vector('orchestrator-rate-failed', 'a rate limit call whose slot comes after its expiry fails', deliveryStart());
  read(v, R11, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(rateCall, { type: 'rateScheduled', rateId: r });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(callEvent('rate_created', rateData, r, 10), 2, 2));
  const acquireAt = NOW + 2 * HOUR;
  v.answer(c, eventResult(event('rate_failed', { key: 'api', limit: 5, periodMs: 60_000, reason: 'max_wait', acquireAt }, NOW, r)));
  v.replay(resumed({ type: 'rateFailed', at: NOW, rateId: r, acquireAt }));
  completeRun(v, 3, 3);
  v.write(LOCK_SOURCE);
}

// A lock held at once is released, and the release hands the slot on.
{
  const [l] = idsOf('lock');
  const lease = NOW + HOUR;
  const other = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY';
  const v = new Vector('orchestrator-lock-released', 'a lock call held at once is released, and the run the release hands the slot to is woken', deliveryStart());
  read(v, R11, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(lockCall, { type: 'lockScheduled', lockId: l });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(callEvent('lock_created', lockData, l, 11), 2, 2));
  v.answer(c, eventResult({ ...event('lock_acquired', { key: 'db', fencingToken: 7, leaseExpiresAt: lease }, NOW, l), eventId: slotOf(3) }));
  v.replay(resumed({ type: 'lockAcquired', at: NOW, lockId: l, fencingToken: 7, leaseExpiresAt: lease }));
  v.command({ type: 'releaseLock', lockId: l }, { type: 'ok' });
  v.replayed({ type: 'suspended' });
  const [d] = v.calls(call.create(callEvent('lock_released', { fencingToken: 7, acquiredSlot: 3 }, l, 11), 3, 3));
  v.answer(d, ok({ event: { event: event('lock_released', { fencingToken: 7, acquiredSlot: 3, released: true, leaseExpired: false }, NOW, l), allocated: 1,
    lockHandoffs: [{ runId: other, correlationId: 'lock_01JQ8Z5K3M4N5P6Q7R8S9T0VWZ', fencingToken: 8, workflowName: WORKFLOW }] } }));
  v.replay(resumed({ type: 'lockReleased', at: NOW, lockId: l, released: true, leaseExpired: false }));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [e] = v.calls(call.create(end, 4, 4));
  v.answer(e, eventResult(event('run_completed', end.data, NOW)));
  const [w] = v.calls(queueCall({ runId: other, runSpecVersion: 11 }, { specVersion: 11 }));
  v.answer(w, ok({ queued: {} }));
  v.done({ type: 'ack' }).write(`${LOCK_SOURCE} > lockHandoffs`);
}

// A lock call that waits is asked again, and the World's retry time arms
// a timer on the call's grid.
{
  const [l] = idsOf('lock');
  const v = new Vector('orchestrator-lock-waits', 'a waiting lock call is asked again once per delivery and its timer armed on its grid when it is still too early',
    deliveryStart({ meta: { messageId: 'msg_2', attempt: 1, deliveryCount: 1 } }));
  const retryAt = T0 + 60 + 10 * 60_000;
  const created = event('lock_created', { ...lockData, retryAt }, T0 + 60, l);
  read(v, R11, slotted([runCreated(), runStarted(), created]), 3);
  const [c] = v.calls(call.create(callEvent('lock_acquired', { createdSlot: 3 }, l, 11), 3, 3));
  const nextRetry = NOW + 5 * 60_000 + 500;
  v.answer(c, { err: { code: 'too_early', message: 'still waiting', retryAt: nextRetry } });
  // lockTimerAtMs: anchored at the logged retry time, two 4-minute grid steps back.
  queued(v, v.calls(timer(l, T0 + 60 + 2 * 60_000)));
  v.replay(activation());
  v.command(lockCall, { type: 'lockScheduled', lockId: l });
  v.replayed({ type: 'suspended' });
  v.parkRead().done({ type: 'ack' }).write(`${LOCK_SOURCE} > acquireLock; runtime/spec9/wait-timer.js > lockTimerAtMs`);
}

// A lock call the World refuses for good fails the run.
{
  const [l] = idsOf('lock');
  const v = new Vector('orchestrator-lock-refused', 'a lock call the World refuses for good fails the run', deliveryStart());
  read(v, R11, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(lockCall, { type: 'lockScheduled', lockId: l });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(callEvent('lock_created', lockData, l, 11), 2, 2));
  const message = 'lock call was already asked for with another key';
  v.answer(c, { err: { code: 'conflict', message, sentinel: 'lock-request-mismatch' } });
  const cause = new errs.WorkflowWorldError(message);
  await failWith(v, fatalOf(`experimental_lock() call was refused by the World: ${message}`, cause), 2, 2);
  v.write(`${LOCK_SOURCE}; runtime/spec9/suspension-handler.js > lockRefusal; runtime/lock-wake.js > isLockRefusal`);
}

// A release the World refuses as not held after the run ended is let go.
{
  const [l] = idsOf('lock');
  const lease = NOW + HOUR;
  const acquired = { ...event('lock_acquired', { key: 'db', fencingToken: 7, leaseExpiresAt: lease }, T0 + 60, l) };
  const log = slotted([runCreated(), runStarted(), acquired]);
  const v = new Vector('orchestrator-lock-release-after-end', 'a release refused as not held because the run ended is let go', deliveryStart());
  read(v, R11, log, 3);
  v.replay(activation({ type: 'lockAcquired', at: T0 + 60, lockId: l, fencingToken: 7, leaseExpiresAt: lease }));
  v.command(lockCall, { type: 'lockScheduled', lockId: l });
  v.command({ type: 'releaseLock', lockId: l }, { type: 'ok' });
  v.replayed({ type: 'suspended' });
  const [d] = v.calls(call.create(callEvent('lock_released', { fencingToken: 7, acquiredSlot: 3 }, l, 11), 3, 3));
  v.answer(d, { err: { code: 'conflict', message: 'lock not held', sentinel: 'lock-not-held' } });
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run({ ...R11, status: 'cancelled' }) }));
  const { RELEASE_AFTER_RUN_ENDED_MESSAGE } = await import(`${SDK}/@workflow/core/dist/runtime/lock-wake.js`);
  v.info(RELEASE_AFTER_RUN_ENDED_MESSAGE, { workflowRunId: RUN_ID, correlationId: l, message: 'lock not held' });
  v.done({ type: 'ack' }).write(`${LOCK_SOURCE}; runtime/lock-wake.js > isReleaseAfterRunEnded`);
}

// An inline step a stopped delivery left, created under a lock slot whose
// lease has passed, is failed with LockLostError instead of run again.
{
  const [l, s] = idsOf('lock', 'step');
  const lease = NOW - 1000;
  const acquired = event('lock_acquired', { key: 'db', fencingToken: 7, leaseExpiresAt: lease }, T0 + 55, l);
  const v = new Vector('orchestrator-inline-lock-lost', 'an inline step created under a lock slot whose lease has passed is failed with LockLostError instead of run again', inlineStart());
  read(v, R11, slotted([runCreated(), runStarted(), acquired, inlineStarted(s, T0 + 60)]), 4);
  v.replay(activation({ type: 'lockAcquired', at: T0 + 55, lockId: l, fencingToken: 7, leaseExpiresAt: lease }));
  v.command(lockCall, { type: 'lockScheduled', lockId: l });
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  const lost = await stepErrorText(new errs.LockLostError('db', 7, new Date(lease)));
  v.boundary();
  v.reran(s, 1);
  v.log({ level: 'warn', namespace: 'step', message: 'Step retry not run: the lease of a lock slot the run holds has passed', attributes: { workflowRunId: RUN_ID, stepId: s, stepName: STEP, attempt: 2, fencingToken: 7, leaseExpiresAt: new Date(lease).toISOString() } });
  writeOutcome(v, newEvent('step_failed', { stepName: STEP, workflowName: WORKFLOW, attempt: 2, error: b64('devl' + lost) }, s), 4, 4);
  v.replay(resumed({ type: 'stepFailed', at: NOW, correlationId: s, error: val(lost) }));
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${INLINE_SOURCE} (lockLostAtRetry); runtime/spec9/step-executor.js > failStepForLostLock`);
}

// Lock ticks (a World that declares lockTicks).
const TICK_SOURCE = '@workflow/core 5.13.2 runtime/lock-tick.js, runtime/spec9/delivery.js (onLockTick, awaitLockTickArms) and @workflow/world lock-ticks.js';
const tickStart = (fields = {}) => deliveryStart({ deploymentId: 'dpl_a', capabilities: { lockTicks: true }, ...fields });
const gridOf = (at) => Math.ceil(at / 5000) * 5000;
const tickArm = (id, at, deploymentId = 'dpl_a', now = NOW) => queueCall({ __lockTick: true, id, deploymentId }, { deploymentId, idempotencyKey: `lock-tick:${id}:${gridOf(at)}`, ...delayUntil(gridOf(at), now) }, LOCK_TICK_QUEUE);

// A waiting lock call the World answers with a tick has no timer: the
// delivery arms the tick before it ends.
for (const [file, name, armResult, outcome] of [
  ['orchestrator-lock-tick-armed', 'a lock call the World answers with a tick, and no retry time, arms the tick instead of a timer', ok({ queued: {} }), { type: 'ack' }],
  ['orchestrator-lock-tick-arm-fails', 'a delivery whose tick fails to arm is retried, since the waiting call has no timer of its own', { err: { code: 'internal', message: 'queue down' } }, { type: 'retry', message: 'queue.queue failed: queue down', error: { code: 'internal', message: 'queue down' } }],
]) {
  const [l] = idsOf('lock');
  const tick = { id: 'q:db', at: NOW + 12_000 };
  const v = new Vector(file, name, tickStart());
  read(v, R11, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(lockCall, { type: 'lockScheduled', lockId: l });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(callEvent('lock_created', { ...lockData, lockTicks: true }, l, 11), 2, 2));
  v.answer(c, ok({ event: { event: event('lock_created', { ...lockData, lockTicks: true }, NOW, l), allocated: 1, lockTick: tick } }));
  v.parkRead();
  const [a] = v.calls(tickArm(tick.id, tick.at));
  v.answer(a, armResult);
  if (armResult.err) v.log({ level: 'warn', message: 'Could not arm a lock tick; the delivery will be retried to arm it again', attributes: { workflowRunId: RUN_ID, correlationId: l, lockTickId: tick.id, lockTickAt: tick.at, error: armResult.err.message } });
  v.done(outcome).write(TICK_SOURCE);
}

// A tick's delivery runs the tick, wakes the runs it handed slots to, and
// arms the next tick.
const tickDelivery = (fields = {}) => ({
  protocolVersion: 0, message: { __lockTick: true, id: 'q:db', deploymentId: 'dpl_a' }, meta: { queueName: LOCK_TICK_QUEUE, messageId: 'msg_tick' }, now: NOW,
  entropy: b64(Buffer.alloc(32, 7)), deploymentId: 'dpl_a', capabilities: { lockTicks: true },
  registry: { workflows: [WORKFLOW], steps: [] }, ...fields,
});
{
  const v = new Vector('lock-tick', "a lock tick wakes each run it handed a slot to once, and arms the next tick past the margin", tickDelivery());
  const [t] = v.calls({ method: 'locks.tick', input: { id: 'q:db', deploymentId: 'dpl_a' } });
  const other = (n) => `wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VW${n}`;
  v.answer(t, ok({ lockTick: {
    lockHandoffs: [
      { runId: other('A'), correlationId: 'lock_1', fencingToken: 3, workflowName: WORKFLOW, deploymentId: 'dpl_b' },
      { runId: other('A'), correlationId: 'lock_2', fencingToken: 4, workflowName: WORKFLOW, deploymentId: 'dpl_b' },
      { runId: other('B'), correlationId: 'lock_3', fencingToken: 5 },
    ],
    next: { id: 'q:db', at: NOW + 200 },
  } }));
  const [w] = v.calls(queueCall({ runId: other('A'), runSpecVersion: 11 }, { deploymentId: 'dpl_b', specVersion: 11 }));
  v.answer(w, { err: { code: 'internal', message: 'queue down' } });
  const [r] = v.calls(tickArm('q:db', NOW + 1000));
  v.answer(r, ok({ queued: {} }));
  v.log({ level: 'warn', message: 'Handed a lock slot to a run whose workflow name is unknown; it claims it at its backstop', attributes: { grantedRunId: other('B') } });
  v.log({ level: 'warn', message: 'Handed a lock slot to a run but could not wake it; it claims the slot at its backstop', attributes: { grantedRunId: other('A'), correlationId: 'lock_1', error: 'queue down' } });
  v.done({ type: 'ack' }).write(`${TICK_SOURCE} > handleLockTick, lockTickRearmAt; runtime/lock-wake.js > publishLockHandoffWakes`);
}
{
  const v = new Vector('lock-tick-refused', 'a lock tick the World refuses for good is dropped', tickDelivery());
  const [t] = v.calls({ method: 'locks.tick', input: { id: 'q:db', deploymentId: 'dpl_a' } });
  v.answer(t, { err: { code: 'invalid_argument', message: 'unknown tick' } });
  v.log({ level: 'error', message: 'The World refused a lock tick; dropping it', attributes: { lockTickId: 'q:db', messageId: 'msg_tick', error: 'unknown tick' } });
  v.done({ type: 'ack' }).write(`${TICK_SOURCE} > handleLockTick`);
}
{
  // The SDK runs a lock tick before its delivery cap, so a tick past it
  // runs as any other.
  const v = new Vector('lock-tick-past-max-deliveries', 'a lock tick delivered more times than the limit still runs', tickDelivery({ meta: { queueName: LOCK_TICK_QUEUE, messageId: 'msg_tick', attempt: 49, deliveryCount: 49 } }));
  const [t] = v.calls({ method: 'locks.tick', input: { id: 'q:db', deploymentId: 'dpl_a' } });
  v.answer(t, { err: { code: 'invalid_argument', message: 'unknown tick' } });
  v.log({ level: 'error', message: 'The World refused a lock tick; dropping it', attributes: { lockTickId: 'q:db', messageId: 'msg_tick', error: 'unknown tick' } });
  v.done({ type: 'ack' }).write(`${TICK_SOURCE} > handleLockTick; runtime.js (lock ticks are handled before the max delivery check)`);
}
{
  const v = new Vector('lock-tick-unsupported', 'a lock tick on a World that runs none is dropped', tickDelivery({ capabilities: {} }));
  v.log({ level: 'warn', message: 'Dropping a lock tick: this World runs no lock ticks', attributes: { lockTickId: 'q:db', messageId: 'msg_tick' } });
  v.done({ type: 'ack' }).write(`${TICK_SOURCE} > handleLockTick (worldRunsLockTicks)`);
}
{
  const [l] = idsOf('lock');
  const tick = { id: 'q:db', at: NOW + 3_000 };
  const created = event('lock_created', { ...lockData, lockTicks: true }, T0 + 60, l);
  const v = new Vector('orchestrator-lock-claim-tick', 'a claim still waiting with a tick and no retry time is not asked again or timed, and arms the tick',
    tickStart({ meta: { messageId: 'msg_2', attempt: 1, deliveryCount: 1 } }));
  read(v, R11, slotted([runCreated(), runStarted(), created]), 3);
  const [c] = v.calls(call.create(callEvent('lock_acquired', { createdSlot: 3, lockTicks: true }, l, 11), 3, 3));
  v.answer(c, { err: { code: 'too_early', message: 'still waiting', lockTick: tick } });
  v.replay(activation());
  v.command(lockCall, { type: 'lockScheduled', lockId: l });
  v.replayed({ type: 'suspended' });
  v.parkRead();
  const [a] = v.calls(tickArm(tick.id, tick.at));
  v.answer(a, ok({ queued: {} }));
  v.done({ type: 'ack' }).write(`${TICK_SOURCE}; runtime/spec9/delivery.js > acquireLock`);
}

// In-delivery waits for rate limit slots.
const RATE_WAIT_SOURCE = `${SPEC9} > waitForNearRateSlot; runtime/spec9/live-feed.js (DEFAULT_ORCHESTRATOR_RATE_WAIT_MS, RATE_SLOT_MARGIN_MS)`;
const endRun = (v, eventCount, seqInBand, at) => {
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [c] = v.calls(call.create(end, eventCount, seqInBand));
  v.answer(c, eventResult(event('run_completed', end.data, at)));
  v.done({ type: 'ack' });
};
// Claims rate limit call `r`'s slot. A delivery that activated the workflow
// before (`held`) resumes it with the claim; one that did not replays it.
const claimed = (v, r, at, eventCount, held = true) => {
  const [c] = v.calls(call.create(callEvent('rate_acquired', { createdSlot: 3 }, r, 10, at), eventCount, eventCount));
  v.answer(c, eventResult({ ...event('rate_acquired', { createdSlot: 3 }, at, r), eventId: slotOf(eventCount + 1) }));
  if (held) {
    v.replay(resumed({ type: 'rateAcquired', at, rateId: r }));
  } else {
    v.replay(activation({ type: 'rateAcquired', at, rateId: r }));
    v.command(rateCall, { type: 'rateScheduled', rateId: r });
  }
  endRun(v, eventCount + 1, eventCount + 1, at);
};
{
  const [r] = idsOf('rate');
  const acquireAt = NOW + 2_000;
  const v = new Vector('orchestrator-rate-wait', 'a rate limit slot due within the window is waited for in the delivery, after its timer is armed', deliveryStart());
  read(v, R11, slotted([runCreated(), runStarted()]));
  v.replay(activation());
  v.command(rateCall, { type: 'rateScheduled', rateId: r });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(callEvent('rate_created', rateData, r, 10), 2, 2));
  v.answer(c, eventResult({ ...event('rate_created', { ...rateData, acquireAt }, NOW, r), eventId: slotOf(3) }));
  v.parkRead();
  queued(v, v.calls(timer(r, acquireAt)));
  v.slotWait(acquireAt + 15 - NOW).wait(acquireAt + 15);
  v.woke(acquireAt + 15);
  claimed(v, r, acquireAt + 15, 3);
  v.write(RATE_WAIT_SOURCE);
}
{
  const [r] = idsOf('rate');
  const acquireAt = NOW + 3_000;
  const created = event('rate_created', { ...rateData, acquireAt }, T0 + 60, r);
  const log = slotted([runCreated(), runStarted(), created]);
  const v = new Vector('orchestrator-rate-wait-woken', 'a rate limit wait woken early waits on, and reads the log again when the host saw it grow',
    deliveryStart({ meta: { messageId: 'msg_timer', attempt: 1, deliveryCount: 1 }, message: { waitContinuation: { correlationId: r, attempt: 0 } }, methods: PUSHED }));
  readHeld(v, R11, log, 3);
  v.replay(activation());
  v.command(rateCall, { type: 'rateScheduled', rateId: r });
  v.replayed({ type: 'suspended' });
  readAfter(v, []);
  queued(v, v.calls(timer(r, acquireAt, { attempt: 1 })));
  v.slotWait(3_015).wait(acquireAt + 15);
  v.woke(NOW + 1_000);
  v.wait(acquireAt + 15);
  // The World pushes an event the delivery does not know, but the log's
  // tail read again holds nothing new: the workflow stays blocked.
  v.pushed(NOW + 2_000, [{ ...created, eventId: slotOf(log.length + 1) }]);
  v.slotWaitEnded(2_000);
  readAfter(v, [], 'c1+');
  v.pass();
  readAfter(v, [], 'c1++');
  v.slotWait(1_015).wait(acquireAt + 15);
  v.woke(acquireAt + 15);
  claimed(v, r, acquireAt + 15, 3);
  v.write(`${RATE_WAIT_SOURCE}; runtime/spec9/live-feed.js > LiveLogFeed`);
}
{
  const [w, r] = idsOf('wait', 'rate');
  const resumeAt = NOW + 1_000;
  const acquireAt = NOW + 3_000;
  const log = slotted([runCreated(), runStarted(), waitCreated(w, resumeAt, MSG), event('rate_created', { ...rateData, acquireAt }, T0 + 60, r)]);
  const v = new Vector('orchestrator-rate-wait-sleep', 'an in-delivery rate limit wait ends when a sleep falls due before the slot', deliveryStart());
  read(v, R11, log, 4);
  v.replay(activation());
  v.command(sleep(resumeAt), waitScheduled(w));
  v.command(rateCall, { type: 'rateScheduled', rateId: r });
  v.replayed({ type: 'suspended' });
  v.parkRead();
  queued(v, v.calls(timer(w, resumeAt), timer(r, acquireAt)));
  v.slotWait(3_015).wait(resumeAt);
  v.woke(resumeAt).slotWaitEnded(1_000);
  const [c] = v.calls(call.create(newEvent('wait_completed', { resumeAt }, w), 4, 4));
  v.answer(c, eventResult({ ...waitCompleted(w, resumeAt, resumeAt), eventId: slotOf(5) }));
  v.replay(resumed({ type: 'waitCompleted', at: resumeAt, correlationId: w }));
  endRun(v, 5, 5, resumeAt);
  v.write(RATE_WAIT_SOURCE);
}
{
  const [r] = idsOf('rate');
  const acquireAt = NOW - 1000;
  const created = event('rate_created', { ...rateData, acquireAt }, T0 + 60, r);
  const v = new Vector('orchestrator-rate-too-early', 'a rate limit claim the World finds too early is made again after 10 ms',
    deliveryStart({ meta: { messageId: 'msg_timer', attempt: 1, deliveryCount: 1 }, message: { waitContinuation: { correlationId: r, attempt: 0 } } }));
  read(v, R11, slotted([runCreated(), runStarted(), created]), 3);
  const [c] = v.calls(call.create(callEvent('rate_acquired', { createdSlot: 3 }, r, 10), 3, 3));
  v.answer(c, { err: { code: 'too_early', message: 'slot not due' } });
  v.wait(NOW + 10);
  v.woke(NOW + 10);
  claimed(v, r, NOW + 10, 3, false);
  v.write(`${SPEC9} > acquireRate; runtime/spec9/live-feed.js (RATE_TOO_EARLY_RETRY_MS)`);
}
{
  const [r] = idsOf('rate');
  const acquireAt = NOW - 1000;
  const created = event('rate_created', { ...rateData, acquireAt }, T0 + 60, r);
  const v = new Vector('orchestrator-rate-too-early-timer', "a rate limit claim still too early after 10, 20, 40 and 80 ms is left to the call's timer",
    deliveryStart({ meta: { messageId: 'msg_timer', attempt: 1, deliveryCount: 1 }, message: { waitContinuation: { correlationId: r, attempt: 0 } } }));
  read(v, R11, slotted([runCreated(), runStarted(), created]), 3);
  let at = NOW;
  for (const backoff of [10, 20, 40, 80, undefined]) {
    const [c] = v.calls(call.create(callEvent('rate_acquired', { createdSlot: 3 }, r, 10, at), 3, 3));
    v.answer(c, { err: { code: 'too_early', message: 'slot not due' } });
    if (backoff === undefined) break;
    at += backoff;
    v.wait(at);
    v.woke(at);
  }
  queued(v, v.calls(timer(r, at + 1000, { now: v.now })));
  v.replay(activation());
  v.command(rateCall, { type: 'rateScheduled', rateId: r });
  v.replayed({ type: 'suspended' });
  v.parkRead().done({ type: 'ack' }).write(`${SPEC9} > acquireRate; runtime/spec9/live-feed.js (RATE_TOO_EARLY_RETRY_MS)`);
}

// Resilient start: the run's first message carries its creation data.
const runInput = (fields = {}) => ({ input: b64('devl' + INPUT), deploymentId: '', workflowName: WORKFLOW, specVersion: 9, ...fields });
const creationData = (input) => {
  const { specVersion, environment, ...data } = input;
  return data;
};
const notFound = () => ({ err: { code: 'not_found', sentinel: 'run_not_found', message: 'run not found' } });
// The log of a run the World does not have, which the SDK reads with it.
const readUnseen = (v) => {
  const [list] = v.calls(call.list());
  v.answer(list, notFound());
};
// The first delivery of a run's first message writes its run_started
// without reading the run or its log, with the run's key; the World
// answers with the run, and reports the events after run_created.
const slotId = (slot) => `evnt_${String(slot).padStart(26, '0')}`;
const slotEvent = (slot, eventType, data, createdAt) => ({ runId: RUN_ID, eventId: slotId(slot), eventType, ...(data ? { data } : {}), createdAt, specVersion: 9 });
const startFirst = (v, input, reported = []) => {
  const [s, k] = v.startCalls(input);
  const started = slotEvent(2 + reported.length, 'run_started', undefined, T0 + 50);
  v.answer(s, ok({ event: { event: started, events: reported, run: run(), allocated: 1 } })).answer(k, ok({ encryptionKey: null }));
};
{
  const input = runInput({ attributes: { region: 'eu' } });
  const v = new Vector('orchestrator-resilient-start', "a redelivered first message whose run_created never landed creates the run from its run_started, takes the run it answers with, then reads its log", deliveryStart({ meta: { attempt: 2, deliveryCount: 2 }, message: { runInput: input } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, notFound());
  readUnseen(v);
  const [s] = v.calls(call.create(newEvent('run_started', creationData(input)), 0, 1));
  v.answer(s, ok({ event: { event: runStarted(), run: run(), allocated: 1 } }));
  const [list, k] = v.calls(call.list(), call.key());
  v.answer(list, ok({ events: eventsPage({ data: [runCreated(), runStarted()], seqInBand: 2 }) })).answer(k, ok({ encryptionKey: null }));
  v.replay(activation());
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${SPEC9} > orchestrate (full load, resilient start: run = started.run ?? run, then fullLoad), runStartedRequest; in-band-writer.js RESILIENT_START_SNAPSHOT`);
}
{
  const input = runInput();
  const v = new Vector('orchestrator-resilient-start-run-data', "a pending run's run_started carries the creation data of the run's first message, redelivered", deliveryStart({ meta: { attempt: 2, deliveryCount: 2 }, message: { runInput: input } }));
  read(v, { status: 'pending' }, [runCreated()], 1);
  const [s] = v.calls(call.create(newEvent('run_started', creationData(input)), 1, 1));
  v.answer(s, eventResult(runStarted()));
  v.replay(activation());
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${SPEC9} > runStartedRequest`);
}
for (const [file, error] of [
  ['orchestrator-resilient-start-hook-conflict', { err: { code: 'conflict', sentinel: 'hook_conflict', message: 'token taken', conflictingRunId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY' } }],
  ['orchestrator-resilient-start-hook-rejected', { err: { code: 'invalid_argument', sentinel: 'START_HOOK_ADMISSION_REJECTED', message: 'start hook rejected' } }],
]) {
  const input = runInput({ startHook: { token: 'order-1' } });
  // What the SDK's `ackRefusedStartHookCandidate` logs as it acknowledges.
  const refusal = error.err.sentinel === 'hook_conflict'
    ? { level: 'info', message: 'Start Hook candidate refused: another run owns the token, skipping', attributes: { workflowRunId: RUN_ID, conflictingRunId: error.err.conflictingRunId } }
    : { level: 'error', message: 'Start Hook candidate permanently rejected by the World, skipping', attributes: { workflowRunId: RUN_ID, error: error.err.message } };
  // With turbo off, the first delivery reads the run before it starts it.
  const v = new Vector(file, 'a start hook candidate the World refuses never becomes a run, and its message is acknowledged', deliveryStart({ message: { runInput: input }, optimizations: { turbo: false } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, notFound());
  readUnseen(v);
  const [s] = v.calls(call.create(newEvent('run_started', creationData(input)), 0, 1));
  v.answer(s, error);
  v.hookRefused(error).log(refusal).done({ type: 'ack' }).write(`${SPEC9} > orchestrate; runtime/start-hook-delivery.js ackRefusedStartHookCandidate`);
  // Otherwise its first delivery starts the run without reading it, as
  // the SDK's start hook first delivery does, and the refusal of that
  // start acknowledges the message.
  const w = new Vector(file.replace('resilient-start', 'first-start'), "a start hook candidate's first delivery starts the run without reading it, and a refusal of that start acknowledges its message", deliveryStart({ message: { runInput: input } }));
  const [f, k] = w.startCalls(input);
  w.answer(f, error).answer(k, ok({ encryptionKey: null }));
  w.hookRefused(error).log(refusal).done({ type: 'ack' }).write(`${SPEC9} > orchestrate (startHookFirstDelivery); runtime/start-hook-delivery.js ackRefusedStartHookCandidate`);
}

// A run's first message from a client in another environment is refused
// before anything is written, as runtime.js refuseCrossEnvironmentDelivery
// does; an unknown environment on either side skips the check.
// The SDK's `refuseCrossEnvironmentDelivery` error, logged by its run logger.
const crossEnvironment = (creator, current, pinnedDeploymentId) => ({
  level: 'error',
  message:
    `Refusing to run this workflow: it was created in the "${creator}" ` +
    `environment but this deployment runs in "${current}". ` +
    'Executing it here would create a second copy of the same run id in ' +
    'both environments — one pending forever, one running — so the queue ' +
    'message is being discarded without executing and without retrying. ' +
    'The client that called start() wrote the run to its own environment ' +
    'but addressed the queue message to a deployment in another one. Check ' +
    'that the environment that client authenticates as (WORKFLOW_VERCEL_ENV ' +
    "for CLI and CI clients, or the OIDC token's environment inside a " +
    'deployment) matches the environment of the deployment it targets. The ' +
    `run it created is still pending in "${creator}" and will ` +
    'not run.',
  attributes: { workflowRunId: RUN_ID, workflowName: WORKFLOW, creatorEnvironment: creator, currentEnvironment: current, pinnedDeploymentId },
});
{
  const v = new Vector('orchestrator-environment-mismatch', "a run's first message created in another environment is acknowledged without a write",
    deliveryStart({ environment: 'preview', message: { runInput: runInput({ environment: 'production' }) } }));
  v.log(crossEnvironment('production', 'preview', runInput().deploymentId)).done({ type: 'ack' });
  v.write(`@workflow/core 5.13.2 runtime.js refuseCrossEnvironmentDelivery`);
}
for (const [file, name, environment, creator] of [
  ['orchestrator-environment-match', "a run's first message created in the host's environment runs", 'production', 'production'],
  ['orchestrator-environment-unknown', "a host whose World has no environment runs a run's first message from any", '', 'production'],
]) {
  const input = runInput({ environment: creator });
  const v = new Vector(file, name, deliveryStart({ ...(environment ? { environment } : {}), message: { runInput: input } }));
  startFirst(v, input);
  v.replay(activation());
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`@workflow/core 5.13.2 runtime.js refuseCrossEnvironmentDelivery`);
}

// The first delivery of a run's first message starts the run without
// reading it, and replays from what the run_started's answer holds.
{
  const input = runInput();
  const v = new Vector('orchestrator-first-start', "the first delivery of a run's first message writes run_started without reading the run or its log, and replays from the run the World answers with", deliveryStart({ message: { runInput: input } }));
  startFirst(v, input);
  v.replay(activation());
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${SPEC9} > startTurbo, turboRunCreatedEvent (the log holds run_created at the first slot, rebuilt from runInput), absorbWrite`);
}
{
  const input = runInput();
  const at = T0 + 20;
  const attrs = slotEvent(2, 'attr_set', { changes: [{ key: 'region', value: 'eu' }], writer: { type: 'client' } }, at);
  const v = new Vector('orchestrator-first-start-reported', "an event another writer appended before the first delivery's run_started, which its answer reports, is in the log the workflow replays", deliveryStart({ message: { runInput: input } }));
  startFirst(v, input, [attrs]);
  v.replay(activation());
  completeRun(v, 3, 2);
  v.write(`${SPEC9} > absorbWrite (the run_started's report joins the log)`);
}
{
  const input = runInput();
  const v = new Vector('orchestrator-first-start-eventless', "a first delivery whose run_started a World answers with the run alone replays from the creation it holds, the start joining no log", deliveryStart({ message: { runInput: input } }));
  const [s, k] = v.startCalls(input);
  v.answer(s, ok({ event: { run: run(), allocated: 1 } })).answer(k, ok({ encryptionKey: null }));
  v.replay(activation());
  completeRun(v, 1, 2);
  v.write(`${SPEC9} > startTurbo, absorbWrite; the SDK's Postgres World answers a running run's run_started without its event`);
}
{
  const v = new Vector('orchestrator-running-without-start', "a running run whose log holds no run_started has one written before its workflow replays", deliveryStart());
  read(v, {}, [runCreated()], 1);
  const [s] = v.calls(call.create(newEvent('run_started'), 1, 1));
  v.answer(s, ok({ event: { event: runStarted(), run: run(), allocated: 1 } }));
  v.replay(activation());
  completeRun(v, 2, 2);
  v.write(`${SPEC9} > runSpec9Delivery (hasRunStarted reads the log, not the run's status)`);
}
{
  const v = new Vector('orchestrator-key-unreadable', "a delivery whose run's key can't be read is retried, and writes nothing", deliveryStart());
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  const [list, k] = v.calls(call.list(), call.key());
  v.answer(list, ok({ events: eventsPage({ data: [runCreated(), runStarted()], seqInBand: 2 }) })).answer(k, { err: { code: 'internal', message: 'key lookup failed' } });
  v.done({ type: 'retry', message: 'runs.getEncryptionKey failed: key lookup failed', error: { code: 'internal', message: 'key lookup failed' } }).write(`${SPEC9} > encryptionKey.value (rejects the delivery where it is first awaited)`);
}
for (const [file, name, answer] of [
  ['orchestrator-first-start-started', "a first delivery whose run_started finds the run started reads the run and its log", { err: { code: 'conflict', sentinel: 'run_already_started', message: 'run already started' } }],
  ['orchestrator-first-start-superseded', "a first delivery whose run_started another orchestrator's write fenced off waits for its message again", { err: { code: 'conflict', sentinel: 'in_band_superseded', message: 'in-band position moved' } }],
  ['orchestrator-first-start-partial', "a first delivery whose run_started reports only part of the log behind it reads the run and its log", ok({ event: { event: slotEvent(4, 'run_started', undefined, T0 + 50), events: [], hasMore: true, run: run(), allocated: 1 } })],
]) {
  const input = runInput();
  const v = new Vector(file, name, deliveryStart({ message: { runInput: input } }));
  const [s, k] = v.startCalls(input);
  v.answer(s, answer).answer(k, ok({ encryptionKey: null }));
  if (answer.err?.sentinel === 'in_band_superseded') {
    v.done({ type: 'redeliver', after: 1000 }, { exitReason: 'superseded:in-band position moved' }).write(`${SPEC9} > runSpec9Delivery (exit superseded; turboStartFailure is no EntityConflictError)`);
    continue;
  }
  // A refused start restarts in place, as the SDK logs it.
  const refused = answer.err !== undefined;
  if (refused) v.live(START_CONFLICT_RESTART, { workflowRunId: RUN_ID, turbo: true, code: 'RUN_ALREADY_STARTED', deliveryCount: 1 });
  const log = [slotEvent(1, 'run_created', { workflowName: WORKFLOW, input: b64('devl' + INPUT) }, T0), slotEvent(2, 'run_started', undefined, T0 + 50)];
  if (!refused) {
    // The turbo path replays from the creation it holds, and reads the log
    // once the pass is over.
    v.replay(activation());
    v.replayed({ type: 'suspended' });
    readAgain(v, {}, [...log, slotEvent(3, 'attr_set', { changes: [{ key: 'region', value: 'eu' }], writer: { type: 'client' } }, T0 + 60), slotEvent(4, 'run_started', undefined, T0 + 50)], 2);
    v.pass();
    v.done({ type: 'ack' }).write(`${SPEC9} > absorbWrite (logBehind)`);
    continue;
  }
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  const [list, key] = v.calls(call.list(), call.key(runInput().deploymentId));
  v.answer(list, ok({ events: eventsPage({ data: log, seqInBand: 2 }) })).answer(key, ok({ encryptionKey: null }));
  v.replay(activation());
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }, { exitReason: 'start-conflict-restart' }).write(`${SPEC9} > restartAfterStartConflict, fullLoad`);
}

// A step whose arguments failed to serialize is recorded as failed, as the
// SDK's finalizeUnserializableStep records it, and the workflow takes its
// error in the same delivery; a later orchestrator that finds the placeholder
// input without the failure completes the failure instead of running it.
const { unserializableStepInputPlaceholder } = await import(`${SDK}/@workflow/core/dist/runtime/unserializable-step.js`);
const placeholderInput = b64(await ser.dehydrateStepArguments(unserializableStepInputPlaceholder(), RUN_ID, undefined, globalThis, false, true));
const { formatSerializationError } = await import(`${SDK}/@workflow/core/dist/serialization/errors.js`);
// The SerializationError the SDK fails such a step with.
const argumentsFailure = () => {
  const { message, hint } = formatSerializationError('step arguments', undefined);
  return new errs.SerializationError(message, { hint });
};
const argumentsError = () => stepErrorText(argumentsFailure());
{
  const [s] = idsOf('step');
  const error = await argumentsError();
  const v = new Vector('orchestrator-step-arguments-unserializable', "a step whose arguments failed to serialize is created with the SDK's placeholder input and failed, and the workflow takes its error", inlineStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command({ type: 'step', stepName: STEP, input: '', inputError: val(error) }, scheduled(s));
  v.replayed({ type: 'suspended' });
  const created = newEvent('step_created', { stepName: STEP, workflowName: WORKFLOW, input: placeholderInput, inline: true, creatorMessageId: MSG }, s);
  const failed = newEvent('step_failed', { stepName: STEP, attempt: 1, error: b64('devl' + error) }, s);
  v.boundary();
  v.ofRun('warn', 'Step arguments failed to serialize; failing the step so the workflow can observe the error', { correlationId: s, stepName: STEP, error: argumentsFailure().message });
  // Each goes out as its own write, as finalizeUnserializableStep awaits them.
  const [b] = v.calls(call.create(created, 2, 2));
  v.answer(b, eventResult(event('step_created', created.data, NOW, s)));
  const [f] = v.calls(call.create(failed, 3, 3));
  v.answer(f, eventResult(event('step_failed', failed.data, NOW, s)));
  v.replay(resumed({ type: 'stepFailed', at: NOW, correlationId: s, error: val(error) }));
  completeRun(v, 4, 4);
  v.write(`${SPEC9} > runWorkflowDelivery; runtime/spec9/step-wait-creation.js finalizeUnserializableStep; runtime/unserializable-step.js`);
}
{
  const [s] = idsOf('step');
  const error = await argumentsError();
  const created = event('step_created', { stepName: STEP, workflowName: WORKFLOW, input: placeholderInput, inline: true, creatorMessageId: MSG }, T0 + 60, s);
  const v = new Vector('orchestrator-step-arguments-placeholder', "an orchestrator that finds a step's placeholder input without its failure fails the step with a SerializationError instead of running it", inlineStart());
  read(v, {}, [runCreated(), runStarted(), created], 3);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  v.boundary();
  writeOutcome(v, newEvent('step_failed', { stepName: STEP, workflowName: WORKFLOW, attempt: 1, error: b64('devl' + error) }, s), 3, 3);
  v.replay(resumed({ type: 'stepFailed', at: NOW, correlationId: s, error: val(error) }));
  completeRun(v, 4, 4);
  v.write(`${SPEC9} > runWorkflowDelivery; runtime/spec9/step-executor.js isUnserializableStepInputPlaceholder`);
}

// A step created within the margin before the end of the inline window is queued.
{
  const [s] = idsOf('step');
  const v = new Vector('orchestrator-inline-margin', 'a step created within inlineStepDeadlineMargin of the end of the inline window is created and queued', inlineStart({ limits: { maxInlineStepsDuration: 60_000 } }));
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, false]], 2, 2);
  queue(v, [stepMessage(s)]);
  v.parkRead().done({ type: 'ack' }).write(`${INLINE_SOURCE}; runtime/spec9/deadline.js (mayStartInlineStep, WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS default 60s)`);
}

// Another writer's events that a write reports from the slots it skipped reach the workflow.
const skippedBatchResult = (own, skipped) => ok({ eventBatch: { results: [{ ok: { event: own, allocated: 1 } }], events: skipped } });
{
  const [[h, t], s] = drawsOf('hook', 'step');
  const v = new Vector('orchestrator-inline-hook-skipped', "a hook payload in a slot an inline step's start skipped is replayed as soon as the step starts, without waiting for the step", inlineStart());
  read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })], 3);
  v.replay(activation(createdJob(h)));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  const started = newEvent('step_started', { stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT), inline: true }, s);
  const [b] = v.calls(call.batch([started], 3, 3));
  const received = hookReceived(h, t, '[5]', NOW - 5);
  v.answer(b, skippedBatchResult(inlineStarted(s), [received]));
  v.steps(runStep(s, 1, NOW), NOW);
  v.woke(NOW);
  v.replay(resumed({ type: 'hookReceived', at: NOW - 5, hookId: h, payload: val('[5]') }));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [e] = v.calls(call.create(end, 5, 4));
  v.answer(e, eventResult(event('run_completed', end.data, NOW)));
  v.steps();
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[2]') }, s), 6, 5);
  v.done({ type: 'ack' });
  v.write(`${INLINE_SOURCE} (awaitInlineProgress: a body's step_started joins the log only once it settles (pendingAbsorbs), so another writer's event in a slot it skipped reaches the delivery through the live feed as an event that isn't its own, which wakes it)`);
}
{
  const [[h, t], s] = drawsOf('hook', 'step');
  const v = new Vector('orchestrator-hook-skipped', 'a hook payload in a slot the declarations skipped is replayed before the delivery acknowledges', deliveryStart());
  read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })], 3);
  v.replay(activation(createdJob(h)));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('step_created', stepCreatedData(STEP, true), s)], 3, 3));
  const received = hookReceived(h, t, '[5]', NOW - 5);
  v.answer(b, skippedBatchResult(stepCreated(s, NOW, STEP, true), [received]));
  queue(v, [stepMessage(s)]);
  v.replay(resumed({ type: 'hookReceived', at: NOW - 5, hookId: h, payload: val('[5]') }));
  completeRun(v, 5, 4);
  v.write(`${SPEC9} > runWorkflowDelivery (suspend: an event that landed after the VM decided is replayed now, rather than left to its own wake)`);
}

// Incremental activations: the SDK holds the workflow between the
// activations of a delivery, and the core starts it over only when the log
// is out of step with it.
const INCREMENTAL_SOURCE = `${SPEC9} > runWorkflowDelivery (retained VM session: a full load drops it)`;

// A write that reports another writer's events, but not all of them, reads
// the log again and replays the workflow from its start.
{
  const [[h, t], s] = drawsOf('hook', 'step');
  const v = new Vector('orchestrator-replay-forced', "a write that reports only some of another writer's events reads the log again and replays the workflow from its start", deliveryStart());
  const before = [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })];
  read(v, {}, before, 3);
  v.replay(activation(createdJob(h)));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('step_created', stepCreatedData(STEP, true), s)], 3, 3));
  const received = hookReceived(h, t, '[5]', NOW - 5);
  const created = stepCreated(s, NOW, STEP, true);
  v.answer(b, ok({ eventBatch: { results: [{ ok: { event: created, allocated: 1 } }], events: [received], hasMore: true } }));
  queue(v, [stepMessage(s)]);
  read(v, {}, [...before, received, created], 5, false);
  v.replay(resumed({ type: 'hookReceived', at: NOW - 5, hookId: h, payload: val('[5]') }));
  completeRun(v, 5, 5);
  v.write(`${INCREMENTAL_SOURCE}; ${SPEC9} (hasMore)`);
}

// Another writer's declaration of a call the workflow reached replays the
// workflow from its start.
{
  const [[h, t], s] = drawsOf('hook', 'step');
  const v = new Vector('orchestrator-replay-forced-declaration', "another writer's record of a call the workflow already made replays the workflow from its start", inlineStart({ methods: PUSHED }));
  const before = [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })];
  read(v, {}, before, 3);
  v.replay(activation(createdJob(h)));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, true]], 3, 3);
  v.steps(runStep(s, 1, NOW));
  // The World pushes the log, which holds the step's start under another
  // writer's event, and the whole log read again holds the same.
  const theirs = { ...createdEvents[s], eventId: 'evnt_01JQ8Z5K3M00000000000000ZZ' };
  const grown = [...before, theirs, hookReceived(h, t, '[5]', NOW + 5)];
  v.pushed(NOW + 10, grown);
  readAgain(v, {}, grown, 5);
  v.replay(activation(createdJob(h), { type: 'hookReceived', at: NOW + 5, hookId: h, payload: val('[5]') }));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [e] = v.calls(call.create(end, 5, 5));
  v.answer(e, eventResult(event('run_completed', end.data, NOW + 10)));
  v.steps();
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[2]') }, s), 6, 6);
  v.done({ type: 'ack' });
  v.write(INCREMENTAL_SOURCE);
}

// A command the resumed workflow sends that the log records otherwise
// diverges, and the delivery replays the workflow from its start.
{
  const [s1, s2] = idsOf('step', 'step');
  const v = new Vector('orchestrator-resumed-diverges', 'a command of a resumed workflow that the log records otherwise diverges, and the workflow replays from its start', inlineStart({ limits: { maxInlineSteps: 1, runAheadDepth: 0 } }));
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true]], 2, 2);
  v.steps(runStep(s1, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  // The outcome's write reports another writer's record of the next step,
  // under another name.
  const done = newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[9]'), ...latency({ events: log }) }, s1);
  const [c] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: done, options: { eventCount: 3, inBand: true, expectedSeqInBand: 3 } } });
  const refund = stepCreated(s2, NOW, 'refund');
  const completed = event('step_completed', done.data, NOW, s1);
  v.answer(c, ok({ event: { event: completed, allocated: 1, events: [refund] } }));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[9]') }));
  const reason = `Replay divergence: step event step_created for ${s2} belongs to "refund", but the current step consumer is "${STEP}"`;
  v.command(schedule(), { type: 'diverged', reason });
  v.replayed({ type: 'stopped' });
  v.diverged({ eventId: refund.eventId, log: [...log, createdEvents[s1], refund, completed], message: divergenceMessage(reason, refund.eventId) });
  // The fresh read finds the log as the workflow declares it.
  v.ahead.clear();
  read(v, {}, [runCreated(), runStarted(), createdEvents[s1], completed, stepCreated(s2, NOW)], 5, false);
  v.replay(activation({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[9]') }));
  v.command(schedule(), scheduled(s1));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${INCREMENTAL_SOURCE}; ${SPEC9} > replay recovery`);
}

// A run cancelled while the SDK holds its workflow ends the delivery, which
// discards the workflow.
{
  const [s1, s2] = idsOf('step', 'step');
  const v = new Vector('orchestrator-cancelled-mid-delivery', 'a run cancelled while the SDK holds its resumed workflow is acknowledged, and the workflow discarded with the delivery', inlineStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true]], 2, 2);
  v.steps(runStep(s1, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[9]'), ...latency({ events: log }) }, s1), 3, 3);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[9]') }));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  const started = newEvent('step_started', { stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT), inline: true }, s2);
  const ahead1 = { eventType: 'step_completed', correlationId: s1, createdAt: NOW, occurredAt: NOW };
  startAhead(v, spanLatency(runStep(s2, 1, NOW), latency({ events: [...log, createdEvents[s1], ahead1], retained: true })));
  const [b] = v.calls(call.batch([started], 4, 4));
  v.answer(b, ok({ eventBatch: { results: [err('entity_conflict', 'run is cancelled')] } }));
  // The start the step ran ahead of is refused: the delivery waits for the
  // step's body, drops its outcome and reads the run again.
  const reason = 'a speculative step_started was refused (409: run is cancelled)';
  v.startRefused(s2, 1, 'run is cancelled').stopAhead().live('Run-ahead stopped before writing from a speculative state; continuing in place from a fresh load', { workflowRunId: RUN_ID, reason, runAheadRestarts: 1 });
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  const cancelled = event('run_cancelled', {}, NOW);
  readInPlace(v, [...log, createdEvents[s1], cancelled], 3);
  v.log({ level: 'debug', message: 'Run reached terminal event, exiting', attributes: { workflowRunId: RUN_ID, eventId: cancelled.eventId, eventType: 'run_cancelled' } }).done({ type: 'ack' }, { exitReason: `run-ahead-restart:${reason}` }).write(`${INCREMENTAL_SOURCE}; ${SPEC9} > runEndedUnderReplay`);
}

// Fifty inline steps run one after another in one delivery: each activation
// after the first carries one job, and the workflow sends one command, so
// what crosses between the core and the SDK grows with the steps.
{
  const STEPS = 50;
  const steps = idsOf(...Array.from({ length: STEPS }, () => 'step'));
  const v = new Vector('orchestrator-incremental-linear', `${STEPS} inline steps in one delivery activate the workflow once each, with only the new step's result`, inlineStart({ limits: { maxInlineSteps: STEPS } }));
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  let count = 2;
  const seen = [...log];
  steps.forEach((s, i) => {
    v.command(schedule(), scheduled(s));
    v.replayed({ type: 'suspended' });
    // The first step measures TTFS, and each after it, from the workflow
    // the SDK holds, STSO.
    const telemetry = latency({ events: [...seen], retained: i > 0 });
    declareInline(v, [[s, true]], count, count);
    v.steps(runStep(s, 1, NOW));
    stepOutcome(v, { type: 'completed', output: val(`[${i}]`) });
    const written = writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64(`devl[${i}]`), ...telemetry }, s), count + 1, count + 1);
    seen.push(createdEvents[s], written);
    count += 2;
    v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val(`[${i}]`) }));
  });
  completeRun(v, count, count);
  v.write(INCREMENTAL_SOURCE);
}

// Running ahead of an inline step's result, on a World whose batches stop
// at a refused outcome.
const RUN_AHEAD_SOURCE = `${SPEC9} (run-ahead: runtime/out-of-band-observation.js, runtime/spec9/run-ahead.js); runtime/spec9/in-band-writer.js > InBandWriter (coalescesAhead)`;
const aheadStart = (fields = {}) => inlineStart({ capabilities: { batchOutcomeBarrier: true }, ...fields });
const completedData = (output) => ({ stepName: STEP, workflowName: WORKFLOW, result: b64(`devl${output}`) });
const inlineStartedData = () => ({ stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT), inline: true });

// The workflow takes each result before its write, and the next step's body
// runs before its start is written.
{
  const [s1, s2] = idsOf('step', 'step');
  const v = new Vector('orchestrator-run-ahead', "the workflow takes an inline step's result before its step_completed is written, and runs the next step before its step_started is", aheadStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true]], 2, 2);
  v.steps(runStep(s1, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  const done1 = newEvent('step_completed', { ...completedData('[1]'), ...latency({ events: log }) }, s1);
  // The outcome goes out as the workflow takes it, and what the workflow
  // decides from it follows in the writer's next batch.
  const [a] = v.calls(call.batch([done1], 3, 3));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  // The next step follows the outcome the workflow took ahead, which the
  // log holds until the batch carries it.
  const ahead1 = { eventType: 'step_completed', correlationId: s1, createdAt: NOW, occurredAt: NOW };
  const telemetry2 = latency({ events: [...log, createdEvents[s1], ahead1], retained: true });
  const start2 = newEvent('step_started', inlineStartedData(), s2);
  // The next step's body starts while its start waits for the writer, as the
  // SDK's speculative creation, and its outcome waits for its start.
  v.startEarly(...runStep(s2, 1, NOW));
  v.answer(a, batchResult([event('step_completed', done1.data, NOW, s1)]));
  const [b] = v.calls(call.batch([start2], 4, 4));
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s2, output: val('[2]') }));
  // The answer waits for the workflow.
  v.answer(b, batchResult([inlineStarted(s2)]));
  const done2 = newEvent('step_completed', { ...completedData('[2]'), ...telemetry2 }, s2);
  v.replayed({ type: 'completed', output: val('[1]') });
  const [c] = v.calls(call.batch([writtenAhead(done2)], 5, 5));
  v.answer(c, batchResult([event('step_completed', done2.data, NOW, s2)]));
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [d] = v.calls(call.create(end, 6, 6));
  v.answer(d, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write(RUN_AHEAD_SOURCE);
}

// A refused outcome refuses what the workflow decided from it, and ends the
// delivery as a refused outcome write does.
{
  const [s1, s2] = idsOf('step', 'step');
  const v = new Vector('orchestrator-run-ahead-refused', "a batch that refuses the outcome the workflow ran ahead of refuses the start it decided from it, and the delivery ends as a refused outcome write ends it", aheadStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true]], 2, 2);
  v.steps(runStep(s1, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  const [b] = v.calls(call.batch([newEvent('step_completed', { ...completedData('[1]'), ...latency({ events: log }) }, s1)], 3, 3));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  // The next step's body starts while the batch is written: the delivery
  // waits for it and drops its outcome, as the SDK reports a start the
  // World's answer refused.
  const ahead1 = { eventType: 'step_completed', correlationId: s1, createdAt: NOW, occurredAt: NOW };
  v.startEarly(...spanLatency(runStep(s2, 1, NOW), latency({ events: [...log, createdEvents[s1], ahead1], retained: true })));
  v.stopAhead({ disabled: false });
  v.answer(b, ok({ eventBatch: { results: [err('run_expired', 'run is cancelled')] } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run({ status: 'cancelled' }) }));
  v.steps();
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  v.startRefused(s2, 1, 'run is cancelled');
  v.log(runEndedLog('cancelled', 'run is cancelled')).done({ type: 'ack' }).write(`${RUN_AHEAD_SOURCE}; ${SPEC9} > runEndedUnderReplay; runtime/spec9/step-executor.js > BatchStartReports`);
}

// A write that cannot carry the outcome goes once the outcome is written
// alone.
{
  const [s1, [h, t]] = drawsOf('step', 'hook');
  const v = new Vector('orchestrator-run-ahead-alone', "the outcome the workflow ran ahead of is written alone before a hook's write, which cannot carry it", aheadStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true]], 2, 2);
  v.steps(runStep(s1, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  const done1 = newEvent('step_completed', { ...completedData('[1]'), ...latency({ events: log }) }, s1);
  const [a] = v.calls(call.batch([done1], 3, 3));
  v.answer(a, batchResult([event('step_completed', done1.data, NOW, s1)]));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  v.command(createHook(), hookCreated(h, t));
  v.replayed({ type: 'suspended' });
  writeHook(v, newEvent('hook_created', { token: t, isWebhook: false }, h), 4, 4);
  v.parkRead().done({ type: 'ack' }).write(RUN_AHEAD_SOURCE);
}

// At a boundary where another writer can add an event the workflow takes,
// the outcome is written before the workflow takes it.
{
  const [[h, t], s] = drawsOf('hook', 'step');
  const v = new Vector('orchestrator-run-ahead-open-hook', "while the run has an open hook, an inline step's outcome is written before the workflow takes it", aheadStart());
  const before = [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })];
  read(v, {}, before, 3);
  v.replay(activation(createdJob(h)));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, true]], 3, 3);
  v.steps(runStep(s, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  writeOutcome(v, newEvent('step_completed', completedData('[9]'), s), 4, 4);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
  completeRun(v, 5, 5);
  v.write(RUN_AHEAD_SOURCE);
}

// With speculative decisions, the workflow runs ahead with a hook open, and
// the writes it decided carry their consumedThrough mark: the highest slot
// the log held a committed event at (the SDK's consumedThroughNow).
{
  const { allowsSpeculativeDecisions } = await import(`${SDK}/@workflow/core/dist/runtime/constants.js`);
  const { consumptionOrder } = await import(`${SDK}/@workflow/core/dist/runtime/spec9/consumption-order.js`);
  const executionContext = { workflowVm: 'node', allowSpeculativeDecisions: true };
  if (!allowsSpeculativeDecisions(executionContext)) throw new Error('the run allows speculative decisions');
  const [[h, t], s] = drawsOf('hook', 'step');
  const v = new Vector('orchestrator-speculative-decisions', "a run that allows speculative decisions, on a World that stores consumedThrough, runs ahead of an inline step's outcome with a hook open, and marks the writes it makes ahead", aheadStart({ capabilities: { batchOutcomeBarrier: true, consumedThrough: true } }));
  v.speculative = true;
  const before = [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })];
  read(v, { executionContext }, before, 3);
  v.replay(activation(createdJob(h)));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, true]], 3, 3);
  v.steps(runStep(s, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  const consumedThrough = before.length + 1;
  const done = { ...newEvent('step_completed', completedData('[9]'), s), consumedThrough };
  const [c] = v.calls(call.batch([done], 4, 4));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const written = [event('step_completed', done.data, NOW, s), event('run_completed', end.data, NOW)];
  Object.assign(written[0], { consumedThrough });
  // The log replays in slot order: nothing landed below the marks.
  const log = [...before, inlineStarted(s), ...written];
  if (consumptionOrder(log) !== log) throw new Error('the marks reorder nothing');
  v.answer(c, batchResult(written.slice(0, 1)));
  const [d] = v.calls(call.create(end, 5, 5));
  v.answer(d, eventResult(written[1]));
  v.done({ type: 'ack' }).write(`${RUN_AHEAD_SOURCE}; runtime/constants.js > allowsSpeculativeDecisions; runtime/spec9/delivery.js > consumedThroughNow`);
}

// A World that answers a marked write without its consumedThrough would
// replay the log in slot order: as the SDK's checkConsumedThrough, the
// delivery stops its run-ahead, makes no more marked writes (and the host
// none for the World, disableRunAheadLiveOrderFor), and continues in place
// from a fresh load, replaying from cold.
{
  const executionContext = { workflowVm: 'node', allowSpeculativeDecisions: true };
  const [[h, t], s] = drawsOf('hook', 'step');
  const v = new Vector('orchestrator-consumed-through-unechoed', "a World that answers a write marked with consumedThrough without the mark stops the delivery's speculative decisions, and the delivery continues in place from a fresh load", aheadStart({ capabilities: { batchOutcomeBarrier: true, consumedThrough: true } }));
  v.speculative = true;
  const before = [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })];
  read(v, { executionContext }, before, 3);
  v.replay(activation(createdJob(h)));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, true]], 3, 3);
  v.steps(runStep(s, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  // The workflow takes the result ahead of its write, and waits on the hook.
  const consumedThrough = before.length + 1;
  const done = { ...newEvent('step_completed', completedData('[9]'), s), consumedThrough };
  const [c] = v.calls(call.batch([done], 4, 4));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
  v.replayed({ type: 'suspended' });
  // The World answers without the mark.
  const written = event('step_completed', done.data, NOW, s);
  v.answer(c, batchResult([written]));
  v.live('Run-ahead stopped before writing from a speculative state; continuing in place from a fresh load', { workflowRunId: RUN_ID, reason: 'the World does not return the consumedThrough of an in-band write', runAheadRestarts: 1 });
  v.stopAhead();
  readInPlace(v, [...before, inlineStarted(s), written], 5);
  v.replay(activation(createdJob(h), { type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  v.parkRead().done({ type: 'ack' }, { exitReason: 'run-ahead-restart:the World does not return the consumedThrough of an in-band write', disableRunAheadLiveOrder: true }).write(`${RUN_AHEAD_SOURCE}; runtime/spec9/delivery.js > checkConsumedThrough; runtime/spec9/run-ahead.js > disableRunAheadLiveOrderFor`);
}

// Hook-resume time to resume: the wake of a hook resume carries when the
// resume started and queued it, and the delivery tracks when it started,
// first replayed and first reached a step (the SDK's
// resumeTrackingFromMessage). The first step that runs inline reports the
// resume's time to resume from when its code started, which the host
// reports with its outcome (computeResumeTtrAttributes); with no step inline, the first step message
// carries the timing on (resumeTimingForMessage).
{
  const RESUME_SOURCE = '@workflow/core 5.13.2 runtime.js > resumeTrackingFromMessage; runtime/resume-latency.js; runtime/spec9/delivery.js > runWorkflowDelivery';
  const { resumeTrackingFromMessage, resumeTimingForMessage, computeResumeTtrAttributes } = await import(`${SDK}/@workflow/core/dist/runtime/resume-latency.js`);
  const hookResumeTiming = { resumeRequestedAtMs: NOW - 300, queuePublishRequestedAtMs: NOW - 280, strategy: 'sequential' };
  // The tracking of the delivery the wake brings, with the boundaries it
  // reached.
  const tracking = (replayStartedAtMs, nextStepEncounteredAtMs) => {
    const tracked = resumeTrackingFromMessage(hookResumeTiming, 'inline');
    tracked.consumerStartedAtMs = NOW;
    tracked.replayStartedAtMs = replayStartedAtMs;
    tracked.nextStepEncounteredAtMs = nextStepEncounteredAtMs;
    tracked.setupSource = 'event_load';
    return tracked;
  };
  for (const inline of [true, false]) {
    const [[h, t], s] = drawsOf('hook', 'step');
    const v = inline
      ? new Vector('orchestrator-resume-ttr-inline', "the first step the wake of a hook resume runs inline reports the resume's time to resume as its code is about to run", inlineStart({ message: { hookResumeTiming } }))
      : new Vector('orchestrator-resume-ttr-dispatched', "with no step to run inline, the first step message the wake of a hook resume queues carries the resume's timing on", deliveryStart({ message: { hookResumeTiming } }));
    const log = [runCreated(), runStarted(), hookCreatedEvent(h, { token: t }), hookReceived(h, t, '[5]', NOW - 290)];
    v.now = NOW + 5;
    read(v, {}, log, 4);
    const replayStarted = v.now;
    v.replay(activation(createdJob(h), { type: 'hookReceived', at: NOW - 290, hookId: h, payload: val('[5]') }));
    v.command(createHook(), hookCreated(h, t));
    v.command(schedule(), scheduled(s));
    v.now = NOW + 12;
    v.replayed({ type: 'suspended' });
    const stepReached = v.now;
    if (inline) {
      const [b] = v.calls(call.batch([newEvent('step_started', inlineStartedData(), s)], 4, 4));
      v.now = NOW + 20;
      v.answer(b, batchResult([inlineStarted(s, NOW + 12)]));
      const codeStartedAt = NOW + 21;
      const resumeAttributes = computeResumeTtrAttributes({
        tracking: tracking(replayStarted, stepReached), attempt: 1,
        stepClaimStartedAtMs: stepReached, stepClaimCompletedAtMs: v.now, stepCodeStartedAtMs: codeStartedAt,
      });
      if (!resumeAttributes) throw new Error('the step reports the resume');
      const [start] = runStep(s, 1, NOW + 12);
      v.steps([start]);
      v.now = NOW + 30;
      v.stepDone(s, { type: 'completed', output: val('[9]') }, codeStartedAt);
      v.stepAttributes(s, resumeAttributes);
      writeOutcome(v, newEvent('step_completed', completedData('[9]'), s), 5, 5);
      v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
      v.replayed({ type: 'suspended' });
    } else {
      const [b] = v.calls(call.batch([newEvent('step_created', stepCreatedData(STEP, true), s)], 4, 4));
      v.now = NOW + 20;
      v.answer(b, batchResult([stepCreated(s, NOW + 12, STEP, true)]));
      const forwarded = resumeTimingForMessage(tracking(replayStarted, stepReached));
      const sent = stepMessage(s, { createdAt: NOW + 12 });
      queue(v, [{ ...sent, message: { ...sent.message, hookResumeTiming: forwarded } }]);
    }
    v.parkRead().done({ type: 'ack' }).write(RESUME_SOURCE);
  }
}

// WORKFLOW_RUN_AHEAD_DEPTH=0 turns running ahead off, as the SDK's
// getRunAheadDepth reads it.
{
  const { getRunAheadDepth } = await import(`${SDK}/@workflow/core/dist/runtime/constants.js`);
  const saved = process.env.WORKFLOW_RUN_AHEAD_DEPTH;
  process.env.WORKFLOW_RUN_AHEAD_DEPTH = '0';
  const runAheadDepth = getRunAheadDepth();
  if (saved === undefined) delete process.env.WORKFLOW_RUN_AHEAD_DEPTH; else process.env.WORKFLOW_RUN_AHEAD_DEPTH = saved;
  if (runAheadDepth !== 0) throw new Error('a depth of 0 turns running ahead off');
  const [s] = idsOf('step');
  const v = new Vector('orchestrator-run-ahead-off', "with a run-ahead depth of 0, an inline step's outcome is written before the workflow takes it", aheadStart({ limits: { runAheadDepth } }));
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s, true]], 2, 2);
  v.steps(runStep(s, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  writeOutcome(v, newEvent('step_completed', { ...completedData('[9]'), ...latency({ events: log }) }, s), 3, 3);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
  completeRun(v, 4, 4);
  v.write(`${RUN_AHEAD_SOURCE}; runtime/constants.js > getRunAheadDepth`);
}

// With another inline step still running, a result the workflow takes
// without declaring anything is written alone before the delivery waits
// again.
{
  const [s1, s2] = idsOf('step', 'step');
  const v = new Vector('orchestrator-run-ahead-parallel', "a result the workflow took ahead of its write, from which it declares nothing, is written before the delivery waits for the step still running", aheadStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true], [s2, true]], 2, 2);
  v.steps([...runStep(s1, 1, NOW), ...runStep(s2, 1, NOW)]);
  awaitedStep = s1;
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  const done1 = newEvent('step_completed', { ...completedData('[1]'), ...latency({ events: log }) }, s1);
  const [a] = v.calls(call.batch([done1], 4, 4));
  v.answer(a, batchResult([event('step_completed', done1.data, NOW, s1)]));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  v.replayed({ type: 'suspended' });
  v.steps();
  awaitedStep = s2;
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  const done2 = newEvent('step_completed', completedData('[2]'), s2);
  const [c] = v.calls(call.batch([done2], 5, 5));
  v.answer(c, batchResult([event('step_completed', done2.data, NOW, s2)]));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s2, output: val('[2]') }));
  completeRun(v, 6, 6);
  v.write(RUN_AHEAD_SOURCE);
}

// A raised hop is capped by the limit a World declares.
hopVector('orchestrator-wait-hops-capped', "a wait's timer hops at the World's queue limit when the host raises its maximum above it",
  { maxQueueDelayMs: 23 * HOUR, limits: { maxInlineSteps: 0, waitContinuationMaxDelay: 48 * HOUR } }, NOW + 50 * HOUR, 23 * HOUR,
  `${WAIT_SOURCE} > waitTimerHopAtMs; spec/worker-protocol.md Waits: a World's queue limit caps the hop`);

// Awaiting runs. The core reads a run's return value with the SDK's step
// `Run#readReturnValue`, and a child's once the child resumes the
// workflow's completion hook or the core's read of finished children, the
// SDK's step `Run.readFinishedRunIds`, names it. Both are inline steps, as
// the SDK runs them, recorded by their step_started. Their IDs are those
// @workflow/builders' SWC transform gives `runtime/run.js`'s steps, and
// their inputs are what `useStep` serializes, `{ args, closureVars,
// thisVal, stateRefs }`, with the `Run` class or instance as `thisVal`.
const RUN_MODULE = '@workflow/core/runtime/run@5.13.2';
const RUN_CLASS_ID = `class//${RUN_MODULE}//Run`;
const READ_FINISHED_RUNS = `step//${RUN_MODULE}//Run.readFinishedRunIds`;
const READ_RETURN_VALUE = `step//${RUN_MODULE}//Run#readReturnValue`;
const CHILD_SOURCE = '@workflow/core 5.13.2 runtime/run.js > Run#returnValue; runtime/child-run-completion.js';
const { Run } = await import(`${SDK}/@workflow/core/dist/runtime/run.js`);
const { registerSerializationClass } = await import(`${SDK}/@workflow/core/dist/class-serialization.js`);
registerSerializationClass(RUN_CLASS_ID, Run);
// A replay binds a state context to the workflow's global, so the inputs it
// writes carry the marker of a workflow that reads state records.
const { StateContext, bindStateContext } = await import(`${SDK}/@workflow/core/dist/serialization/state-refs.js`);
const stepInput = async (value) => {
  bindStateContext(globalThis, new StateContext());
  return Buffer.from(await ser.dehydrateStepArguments(value, RUN_ID, undefined, globalThis)).toString().slice('devl'.length);
};
const readFinishedInput = (runIds) => stepInput({ args: [runIds], closureVars: undefined, thisVal: Run });
// A child's `Run` names the workflow as its parent; another run's does not.
const readValueInput = (runId, child) => stepInput({
  args: [], closureVars: undefined,
  thisVal: new Run(runId, child ? { resilientStart: false, parentRunId: RUN_ID } : { resilientStart: false }),
});
const builtinStarted = (id, name, input, at) => event('step_started', { stepName: name, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + input), inline: true }, at, id);
const builtinCompleted = (id, name, result, at) => event('step_completed', { stepName: name, workflowName: WORKFLOW, result: b64('devl' + result) }, at, id);
const CHILD_RUN = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0CHD';
const awaitRun = (runId, child) => ({ type: 'awaitChildRun', runId, child });
const runAwaited = (awaitId) => ({ type: 'childRunAwaited', awaitId });

// A run the workflow did not start is read by one step, whose result
// reaches the workflow as the run's outcome.
{
  const [s] = idsOf('step');
  const v = new Vector('orchestrator-await-run', "a run the workflow did not start is awaited by reading its return value in a step", deliveryStart());
  const log = [runCreated(), runStarted(), builtinStarted(s, READ_RETURN_VALUE, await readValueInput(OTHER_RUN, false), T0 + 60), builtinCompleted(s, READ_RETURN_VALUE, '[42]', T0 + 80)];
  read(v, {}, log, 4);
  v.replay(activation({ type: 'childRunCompleted', at: T0 + 80, awaitId: s, output: val('[42]') }));
  v.command(awaitRun(OTHER_RUN, false), runAwaited(s));
  completeRun(v, 4, 4);
  v.write(`${CHILD_SOURCE}; ${GW} workflow_test.go`);
}

// A child is awaited on the completion hook: once the hook's creation is
// recorded the core reads the child, finds it finished, and reads its
// value. While the log holds the hook, an activation ends before each job
// that may be the core's own, so the workflow first sends the commands
// that tell whose it is.
{
  const [h, check, value] = drawsOf('hook!', 'step', 'step');
  const token = `wkf_child_run_completion:${RUN_ID}`;
  const v = new Vector('orchestrator-await-child', "a child is awaited on the workflow's completion hook, and its value is read once a read of finished children names it", deliveryStart());
  const log = [
    runCreated(), runStarted(),
    hookCreatedEvent(h, { token, isSystem: true }, T0 + 60),
    builtinStarted(check, READ_FINISHED_RUNS, await readFinishedInput([CHILD_RUN]), T0 + 70),
    builtinCompleted(check, READ_FINISHED_RUNS, `[[1],${JSON.stringify(CHILD_RUN)}]`, T0 + 80),
    builtinStarted(value, READ_RETURN_VALUE, await readValueInput(CHILD_RUN, true), T0 + 90),
    builtinCompleted(value, READ_RETURN_VALUE, '[7]', T0 + 100),
  ];
  read(v, {}, log, 7);
  v.replay(activation());
  v.command(awaitRun(CHILD_RUN, true), runAwaited(CHILD_RUN));
  v.replayed({ type: 'suspended' });
  v.replay(resumed({ type: 'childRunCompleted', at: T0 + 100, awaitId: CHILD_RUN, output: val('[7]') }), { inPass: true });
  completeRun(v, 7, 7);
  v.write(`${CHILD_SOURCE} (ChildRunCompletionDispatcher); ${GW} workflow_test.go`);
}

// Abort controllers. A controller is a system hook whose first payload is
// the abort; the workflow sees it where the log holds it.
const ABORT_SOURCE = '@workflow/core 5.13.2 workflow/abort-controller.js and runtime/suspension-hooks.js';
const { frameAbortStreamPayload } = await import(`${SDK}/@workflow/core/dist/serialization/abort-stream.js`);
const abortPayload = (reason) => reason === undefined ? '[{"aborted":1,"reason":-1},true]' : `[{"aborted":1,"reason":2},true${reason.slice(1, -1) ? ',' + reason.slice(1, -1) : ''}]`;
const createController = () => ({ type: 'createAbortController' });
const controllerCreated = (hookId, token) => ({ type: 'abortControllerCreated', hookId, token, streamName: `strm_${token.slice('abrt_'.length)}_system_abort` });

// An abort the workflow makes is recorded once it suspends: its payload as
// the hook's, then as a frame of the controller's stream, which is closed.
// The workflow saw the abort when it made it, so nothing replays.
{
  const [ulid, h] = drawsOf('abrt', 'hook!');
  const token = ulid;
  const v = new Vector('orchestrator-abort-recorded', "an abort is recorded as its controller hook's payload and its stream's frame once the workflow suspends", deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(createController(), controllerCreated(h, token));
  v.command({ type: 'abort', token }, { type: 'ok' });
  v.replayed({ type: 'suspended' });
  writeHook(v, newEvent('hook_created', { token, isWebhook: false, isSystem: true }, h), 2, 2);
  const payload = abortPayload();
  writeHook(v, newEvent('hook_received', { payload: b64('devl' + payload), token }, h), 3, 3);
  const frame = Buffer.from(frameAbortStreamPayload(Buffer.from('devl' + payload)));
  const stream = { runId: RUN_ID, name: `strm_${token.slice('abrt_'.length)}_system_abort` };
  const [w] = v.calls({ method: 'streams.writeMulti', input: { ...stream, chunks: [b64(frame)] } });
  v.answer(w, ok('done'));
  const [c] = v.calls({ method: 'streams.close', input: stream });
  v.answer(c, ok('done'));
  v.parkRead().done({ type: 'ack' }).write(`${ABORT_SOURCE}; ${GW} cancellation_test.go`);
}

// A replay hands the workflow the abort the log holds, once, with its
// reason, and an abort it makes again records nothing.
{
  const [ulid, h] = drawsOf('abrt', 'hook!');
  const token = ulid;
  const reason = '["stop"]';
  const payload = abortPayload(reason);
  const v = new Vector('orchestrator-abort-replayed', "a replay hands the workflow its recorded abort once, and the abort made again records nothing", deliveryStart());
  const log = [runCreated(), runStarted(), hookCreatedEvent(h, { token, isSystem: true }), hookReceived(h, token, payload, T0 + 70), hookReceived(h, token, payload, T0 + 71)];
  read(v, {}, log, 5);
  v.replay(activation({ type: 'aborted', at: T0 + 70, hookId: h, reason: val('["stop",true,{"aborted":1,"reason":0}]') }));
  v.command(createController(), controllerCreated(h, token));
  v.command({ type: 'abort', token, reason: val(reason) }, { type: 'ok' });
  completeRun(v, 5, 5);
  v.write(`${ABORT_SOURCE}; ${GW} cancellation_test.go`);
}

// The latency telemetry of a delivery that starts its run and runs its
// steps inline, as the host's feeds time it: the first step measures TTFS
// and RSFS from the answer to run_started, the second STSO from the first's
// outcome, each with the replay that scheduled it. The delivery takes the
// SDK's turbo path, so each body starts while the batch creating it is
// written (`optimisticCreation`), its code and its start both at the batch's
// send; its outcome is written once the batch committed, whether it
// returned before the batch's answer, as the first does, or after it.
{
  const [s1, s2] = idsOf('step', 'step');
  const input = runInput();
  const v = new Vector('orchestrator-inline-latency', "a turbo delivery runs each new inline step while the batch creating it is written, and records the latency of its first step from the run's creation and start, and of the next from the previous step's outcome, with the replay that scheduled each", inlineStart({ message: { runInput: input } }));
  const [s, k] = v.startCalls(input);
  const created = slotEvent(1, 'run_created', creationData(input), T0);
  const started = slotEvent(2, 'run_started', undefined, T0 + 50);
  v.now = NOW + 5;
  v.answer(s, ok({ event: { event: started, events: [], run: run(), allocated: 1 } })).answer(k, ok({ encryptionKey: null }));
  const runStartedAt = v.now;
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.now = NOW + 12;
  v.replayed({ type: 'suspended' });
  const first = latency({ events: [created, started], runStartedAt: NOW, replayed: [runStartedAt, v.now], startSentAt: v.now, codeStartedAt: v.now, turbo: true });
  startAhead(v, runStep(s1, 1, v.now));
  const [b1] = v.calls(call.batch([newEvent('step_started', inlineStartedData(), s1)], 2, 2));
  // The step returns before the batch's answer: the workflow takes its
  // result, whose write waits for the start's.
  v.now = NOW + 15;
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  const resumedAt = v.now;
  v.replay(resumed({ type: 'stepCompleted', at: v.now, correlationId: s1, output: val('[1]') }));
  v.now = NOW + 20;
  v.answer(b1, batchResult([inlineStarted(s1, NOW + 12)]));
  v.command(schedule(), scheduled(s2));
  v.now = NOW + 23;
  v.replayed({ type: 'suspended' });
  const done1 = writtenAhead(newEvent('step_completed', { ...completedData('[1]'), ...first }, s1), NOW + 15);
  const [c1] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: done1, options: { eventCount: 3, inBand: true, expectedSeqInBand: 3 } } });
  const completed1 = event('step_completed', done1.data, NOW + 15, s1);
  // The next step runs while its start waits for the writer.
  const second = latency({ events: [created, started, createdEvents[s1], completed1], runStartedAt, replayed: [resumedAt, v.now], retained: true, startSentAt: v.now, codeStartedAt: v.now, turbo: true });
  v.startEarly(...runStep(s2, 1, v.now));
  v.now = NOW + 60;
  v.answer(c1, eventResult(completed1));
  const [b2] = v.calls(call.batch([newEvent('step_started', inlineStartedData(), s2)], 4, 4));
  v.now = NOW + 70;
  v.answer(b2, batchResult([inlineStarted(s2, NOW + 23)]));
  v.now = NOW + 90;
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  const done2 = newEvent('step_completed', { ...completedData('[2]'), ...second }, s2);
  const [c2] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: done2, options: { eventCount: 5, inBand: true, expectedSeqInBand: 5 } } });
  v.answer(c2, eventResult(event('step_completed', done2.data, v.now, s2)));
  v.replay(resumed({ type: 'stepCompleted', at: NOW + 90, correlationId: s2, output: val('[2]') }));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [e] = v.calls(call.create(end, 6, 6));
  v.answer(e, eventResult(event('run_completed', end.data, v.now)));
  v.done({ type: 'ack' }).write(`${INLINE_SOURCE} (turbo, optimisticCreation, reconcileOptimisticStart); runtime/step-latency.js > computeStepLatencyTracking, computeStepLatencyEventData`);
}

// With `WORKFLOW_OPTIMISTIC_INLINE_START=0` turbo keeps its other
// shortcuts, and each inline body starts once the batch creating it
// committed, its start preclaimed by the batch.
{
  const [s1] = idsOf('step');
  const input = runInput();
  const v = new Vector('orchestrator-turbo-optimistic-start-off', "a turbo delivery whose optimistic inline start is turned off starts its inline step once the batch creating it committed", inlineStart({ message: { runInput: input }, optimizations: { optimisticInlineStart: false } }));
  const [s, k] = v.startCalls(input);
  const created = slotEvent(1, 'run_created', creationData(input), T0);
  const started = slotEvent(2, 'run_started', undefined, T0 + 50);
  v.answer(s, ok({ event: { event: started, events: [], run: run(), allocated: 1 } })).answer(k, ok({ encryptionKey: null }));
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  const telemetry = latency({ events: [created, started], runStartedAt: NOW, turbo: true });
  const [b1] = v.calls(call.batch([newEvent('step_started', inlineStartedData(), s1)], 2, 2));
  v.answer(b1, batchResult([inlineStarted(s1)]));
  v.steps(runStep(s1, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  writeOutcome(v, newEvent('step_completed', { ...completedData('[1]'), ...telemetry }, s1), 3, 3);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  completeRun(v, 4, 4);
  v.write(`${INLINE_SOURCE} (turbo, turboOptimistic); runtime/constants.js > isOptimisticInlineStartExplicitlyDisabled`);
}

// A step the deployment doesn't register has no body to start early: it
// fails once the batch creating it committed.
{
  const [s1, s2] = idsOf('step', 'step');
  const input = runInput();
  const v = new Vector('orchestrator-turbo-step-not-registered', "a turbo fan-out fails an inline step the deployment does not register once the batch creating it committed, without starting it", inlineStart({ registry: { workflows: [WORKFLOW], steps: [] }, message: { runInput: input }, limits: { maxInlineSteps: 1 } }));
  const [s, k] = v.startCalls(input);
  const started = slotEvent(2, 'run_started', undefined, T0 + 50);
  v.answer(s, ok({ event: { event: started, events: [], run: run(), allocated: 1 } })).answer(k, ok({ encryptionKey: null }));
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true], [s2, false]], 2, 2);
  v.boundary();
  v.ofRun('error', 'Step function not registered, failing step', { stepId: s1, stepName: STEP });
  const error = new errs.FatalError(`Step "${STEP}" is not registered in the current deployment. This usually indicates a build or bundling issue that caused the step to not be included in the deployment.`);
  const payload = Buffer.from(await ser.dehydrateStepError(noStack(error), RUN_ID, undefined, [], globalThis, true));
  const failed = newEvent('step_failed', { stepName: STEP, workflowName: WORKFLOW, attempt: 1, error: b64(payload) }, s1);
  // The failure is written beside the background step's message.
  const [f, q] = v.calls(
    { method: 'events.create', input: { runId: RUN_ID, event: failed, options: { eventCount: 4, inBand: true, expectedSeqInBand: 4 } } },
    call.queueBatch([stepMessage(s2, { runFields: { startedAt: NOW } })]),
  );
  v.turn.actions.push(v.turn.actions.shift());
  v.answer(q, ok({ queuedBatch: [{ ok: {} }] })).answer(f, eventResult(event('step_failed', failed.data, NOW, s1)));
  v.replay(resumed({ type: 'stepFailed', at: NOW, correlationId: s1, error: val(payload.subarray(4).toString()) }));
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${INLINE_SOURCE} (turbo, optimisticFanOut); runtime/spec9/step-executor.js > executeStep`);
}

// A turbo fan-out (`optimisticFanOut`): the inline body starts while the
// batch creating it and the background step is written, and the
// background step's message goes out once the batch committed.
{
  const [s1, s2] = idsOf('step', 'step');
  const input = runInput();
  const v = new Vector('orchestrator-turbo-fan-out', "a turbo fan-out starts its inline step while the batch creating both steps is written, and queues the background step once it committed", inlineStart({ message: { runInput: input }, limits: { maxInlineSteps: 1 } }));
  const [s, k] = v.startCalls(input);
  const created = slotEvent(1, 'run_created', creationData(input), T0);
  const started = slotEvent(2, 'run_started', undefined, T0 + 50);
  v.answer(s, ok({ event: { event: started, events: [], run: run(), allocated: 1 } })).answer(k, ok({ encryptionKey: null }));
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  const telemetry = latency({ events: [created, started], runStartedAt: NOW, turbo: true, optimistic: true, preclaimed: false });
  // The body starts first, and the batch goes out beside it.
  v.turn.actions.push(...runStep(s1, 1, NOW));
  declareInline(v, [[s1, true], [s2, false]], 2, 2);
  // The background step keeps the inline one's outcome from running ahead.
  v.boundary();
  const [q] = v.calls(call.queueBatch([stepMessage(s2, { runFields: { startedAt: NOW } })]));
  v.watch();
  v.answer(q, ok({ queuedBatch: [{ ok: {} }] }));
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  writeOutcome(v, newEvent('step_completed', { ...completedData('[1]'), ...telemetry }, s1), 4, 4);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${INLINE_SOURCE} (turbo, optimisticFanOut)`);
}

// A body that started ahead of a batch the fence then refuses ran outside
// the log: the delivery waits for it, drops its outcome and asks for its
// message again, as the SDK's creation gate fails the attempt.
{
  const [s1] = idsOf('step');
  const input = runInput();
  const v = new Vector('orchestrator-turbo-start-refused', "a turbo delivery whose batch the fence refuses after its inline body started waits for the body, drops its outcome and asks for its message again", inlineStart({ message: { runInput: input } }));
  const [s, k] = v.startCalls(input);
  const started = slotEvent(2, 'run_started', undefined, T0 + 50);
  v.answer(s, ok({ event: { event: started, events: [], run: run(), allocated: 1 } })).answer(k, ok({ encryptionKey: null }));
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  // The attempt's span carries its latency, though no outcome records it.
  const created = slotEvent(1, 'run_created', creationData(input), T0);
  const telemetry = latency({ events: [created, started], runStartedAt: NOW, replayed: [NOW, NOW], startSentAt: NOW, codeStartedAt: NOW, turbo: true });
  startAhead(v, spanLatency(runStep(s1, 1, NOW), telemetry));
  const [b1] = v.calls(call.batch([newEvent('step_started', inlineStartedData(), s1)], 2, 2));
  v.stopAhead({ disabled: false });
  v.drained = { speculativeWrites: 0, queuedWrites: false, inlineStepsRunning: 1 };
  v.attributes = { ...v.attributes, 'workflow.world_errors': 1, 'workflow.world_errors.write_resends': 0, 'workflow.world_errors.writes_recovered': 0, 'workflow.world_errors.drains': 1, 'workflow.world_errors.drain_ms': 0 };
  v.answer(b1, ok({ eventBatch: { results: [err('in_band_superseded', 'in-band count 2 is behind 3')] } }));
  v.steps();
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  v.startRefused(s1, 1, 'in-band count 2 is behind 3').done({ type: 'redeliver', after: 1000 }, { exitReason: 'superseded:in-band count 2 is behind 3' });
  v.write(`${INLINE_SOURCE} (turbo, optimisticCreation: creationGate); runtime/spec9/step-executor.js > START_REFUSED_WARNING`);
}

// `WORKFLOW_TURBO=0` turns the turbo path off: the first delivery reads the
// run and its log before it starts the run, and records no turbo.
{
  const [s1] = idsOf('step');
  const input = runInput();
  const v = new Vector('orchestrator-turbo-off', "a first delivery with turbo turned off reads the run and its log before starting it, and its inline step runs once the batch creating it committed", inlineStart({ message: { runInput: input }, optimizations: { turbo: false } }));
  read(v, { status: 'pending' }, [runCreated()], 1);
  const [s] = v.calls(call.create(newEvent('run_started', creationData(input)), 1, 1));
  v.answer(s, eventResult(runStarted()));
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  const telemetry = latency({ events: [runCreated(), runStarted()], runStartedAt: NOW });
  declareInline(v, [[s1, true]], 2, 2);
  v.steps(runStep(s1, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  writeOutcome(v, newEvent('step_completed', { ...completedData('[1]'), ...telemetry }, s1), 3, 3);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  completeRun(v, 4, 4);
  v.write(`${SPEC9} > runWorkflowDelivery (turbo); runtime/constants.js > isTurboEnabled`);
}

// A first message older than a first delivery can be may be a platform's
// replay of one that already ran: its delivery reads the run first.
{
  const input = runInput();
  const v = new Vector('orchestrator-turbo-old-message', "a first delivery of a message queued more than 15 seconds before reads the run and its log before starting it", deliveryStart({ message: { runInput: input }, meta: { createdAt: NOW - 15_001, requestId: 'req_1' } }));
  read(v, { status: 'pending' }, [runCreated()], 1);
  const [s] = v.calls(call.create(newEvent('run_started', creationData(input)), 1, 1));
  v.answer(s, eventResult(runStarted()));
  v.replay(activation());
  v.replayed({ type: 'suspended' });
  v.done({ type: 'ack' }).write(`${SPEC9} > runWorkflowDelivery (turbo); runtime/constants.js > TURBO_FIRST_DELIVERY_MAX_AGE_MS, isTurboFirstDeliveryAgeAdmitted`);
}

// Whether the workflow holds a live hook decides whether a step measures
// STSO, as the SDK's suspension counts its hooks (`hookCount`): a hook the
// workflow created and disposed of in the delivery is disposed in its queue
// item, and one a previous delivery disposed of left the queue with its
// `hook_disposed`; neither counts, so the step measures STSO.
{
  const [h, s1, s2] = drawsOf('hook!', 'step', 'step');
  const token = 'order-1';
  const v = new Vector('orchestrator-inline-latency-hook-disposed-before', "a step after a hook a previous delivery disposed of measures STSO", inlineStart());
  const ran = inlineStarted(s1, T0 + 70);
  const log = [runCreated(), runStarted(), hookCreatedEvent(h, { token }), event('hook_disposed', { token }, T0 + 65, h), ran, stepCompleted(s1, '[1]', T0 + 80)];
  read(v, {}, log, 6);
  v.replay(activation(createdJob(h), { type: 'stepCompleted', at: T0 + 80, correlationId: s1, output: val('[1]') }));
  v.command(createHook({ token }), hookCreated(h, token));
  v.command({ type: 'disposeHook', hookId: h }, { type: 'ok' });
  v.command(schedule(), scheduled(s1));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  // The SDK's queue: the new step; the hook left it with its hook_disposed.
  const hooks = suspensionHooks([{ type: 'step', correlationId: s2 }]);
  const telemetry = latency({ events: log, hooks });
  declareInline(v, [[s2, true]], 6, 6);
  v.steps(runStep(s2, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  writeOutcome(v, newEvent('step_completed', { ...completedData('[2]'), ...telemetry }, s2), 7, 7);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s2, output: val('[2]') }));
  completeRun(v, 8, 8);
  v.write(`${HOOK_SOURCE} (hook_disposed leaves the queue); global.js > WorkflowSuspension (hookCount); runtime/step-latency.js > computeStepLatencyTracking`);
}
{
  const [s1, h, s2] = drawsOf('step', 'hook!', 'step');
  const token = 'order-1';
  const v = new Vector('orchestrator-inline-latency-hook-disposed-now', "a step after a hook the workflow created and disposed of in the same delivery measures STSO", inlineStart());
  const ran = inlineStarted(s1, T0 + 70);
  const log = [runCreated(), runStarted(), ran, stepCompleted(s1, '[1]', T0 + 80)];
  read(v, {}, log, 4);
  v.replay(activation({ type: 'stepCompleted', at: T0 + 80, correlationId: s1, output: val('[1]') }));
  v.command(schedule(), scheduled(s1));
  v.command(createHook({ token }), hookCreated(h, token));
  v.command({ type: 'disposeHook', hookId: h }, { type: 'ok' });
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  // The SDK's queue: the hook's item, disposed, and the new step.
  const hooks = suspensionHooks([{ type: 'hook', correlationId: h, token, disposed: true }, { type: 'step', correlationId: s2 }]);
  const telemetry = latency({ events: log, hooks });
  // A hook born and disposed of in one suspension is created, then disposed.
  writeHook(v, newEvent('hook_created', { token, isWebhook: false }, h), 4, 4);
  writeHook(v, newEvent('hook_disposed', { token }, h), 5, 5);
  declareInline(v, [[s2, true]], 6, 6);
  v.steps(runStep(s2, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  writeOutcome(v, newEvent('step_completed', { ...completedData('[2]'), ...telemetry }, s2), 7, 7);
  // The workflow takes the hook's creation it wrote, then the result.
  v.replay(resumed(createdJob(h, NOW), { type: 'stepCompleted', at: NOW, correlationId: s2, output: val('[2]') }));
  completeRun(v, 8, 8);
  v.write(`${HOOK_SOURCE} (disposeHook marks the queue item disposed); runtime/suspension-hooks.js (created before disposed); global.js > WorkflowSuspension (hookCount); runtime/step-latency.js > computeStepLatencyTracking`);
}

// A workflow that writes attributes before its first step replays once
// more to take them: the step's TTFS ends at the attribute write, so the
// write and its replay are not counted.
{
  const [a, s1] = idsOf('attr', 'step');
  const changes = [{ key: 'phase', value: 'init' }];
  const v = new Vector('orchestrator-inline-latency-attributes', "a first inline step after an attribute write measures its TTFS up to the write", inlineStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(setAttrs(changes), { type: 'attributesScheduled', attributesId: a });
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([newEvent('attr_set', attrData(changes), a)], 2, 2));
  const attr = event('attr_set', attrData(changes), NOW, a);
  v.now = NOW + 3;
  v.answer(b, batchResult([attr]));
  const resumedAt = v.now;
  v.replay(resumed({ type: 'attributesSet', attributesId: a }));
  v.command(schedule(), scheduled(s1));
  v.now = NOW + 5;
  v.replayed({ type: 'suspended' });
  const telemetry = latency({ events: [...log, attr], replayed: [resumedAt, v.now], retained: true, startSentAt: v.now, codeStartedAt: NOW + 10 });
  const [b1] = v.calls(call.batch([newEvent('step_started', inlineStartedData(), s1)], 3, 3));
  v.now = NOW + 10;
  v.answer(b1, batchResult([inlineStarted(s1, NOW + 5)]));
  v.steps(runStep(s1, 1, NOW + 5));
  v.now = NOW + 30;
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  const done = newEvent('step_completed', { ...completedData('[1]'), ...telemetry }, s1);
  const [c] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: done, options: { eventCount: 4, inBand: true, expectedSeqInBand: 4 } } });
  v.answer(c, eventResult(event('step_completed', done.data, v.now, s1)));
  v.replay(resumed({ type: 'stepCompleted', at: v.now, correlationId: s1, output: val('[1]') }));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [e] = v.calls(call.create(end, 5, 5));
  v.answer(e, eventResult(event('run_completed', end.data, v.now)));
  v.done({ type: 'ack' }).write(`${INLINE_SOURCE}; runtime/step-latency.js > computeStepLatencyTracking (preStepAttrStartMs)`);
}

// A health check is answered by the core: it writes the answer to the
// check's stream, with the public key of the run the prober is about to
// create, then closes the stream. Its fields are the SDK's, with the
// `@workflow/core` release whose formats the core reads as its
// `workflowCoreVersion`, the spec version the host's World declares as its
// `specVersion` (the SDK's `SPEC_VERSION_CURRENT` when it declares none),
// with `nodeVersion` only from a host on Node.js, `dynamicWorkflowVersion`
// only from one that executes dynamic workflows, and `capabilities` only
// when the World declares them, as it declares them.
{
  const { deriveRunKeyPair, bytesToBase64 } = await import(`${SDK}/@workflow/core/dist/sealed-box.js`);
  const { DYNAMIC_WORKFLOW_VERSION } = await import(`${SDK}/@workflow/core/dist/runtime/helpers.js`);
  const { SPEC_VERSION_CURRENT } = await import(`${SDK}/@workflow/world/dist/spec-version.js`);
  const SOURCE = '@workflow/core 5.13.2 runtime/helpers.js > handleHealthCheckMessage';
  const CHECK = 'hc_01JQ8Z5K3M4N5P6Q7R8S9T0VWX';
  // A World of `capabilities`, or of none when it is null.
  const check = (probe, host = {}, capabilities = { inBandFence: true }) => {
    const start = { ...deliveryStart(), ...host, capabilities };
    if (!capabilities) delete start.capabilities;
    return { ...start, message: { __healthCheck: true, correlationId: CHECK, ...(probe ? { probeRunId: RUN_ID } : {}) }, meta: meta({ queueName: '__wkf_workflow_health_check' }) };
  };
  const stream = { runId: `wrun_hc_${CHECK}`, name: `__health_check__${CHECK}` };
  const answerOf = (publicKey, nodeVersion, dynamic, specVersion = SPEC_VERSION_CURRENT, capabilities = { inBandFence: true }) => JSON.stringify({
    healthy: true, correlationId: CHECK, specVersion, workflowCoreVersion: '5.13.2', nodeVersion, hookResumeInputVersion: 1, childRunCompletionVersion: 1,
    ...(dynamic ? { dynamicWorkflowVersion: DYNAMIC_WORKFLOW_VERSION } : {}),
    ...(publicKey ? { encryptionPublicKey: publicKey } : {}),
    ...(capabilities ? { capabilities } : {}),
    timestamp: NOW,
  });
  {
    const v = new Vector('health-check-probe', "a health check publishes the probed run's public key", check(true));
    const key = Buffer.alloc(32, 9);
    const publicKey = bytesToBase64((await deriveRunKeyPair(new Uint8Array(key))).publicKey);
    const [k] = v.calls({ method: 'runs.getEncryptionKey', input: { runId: RUN_ID, deploymentId: '' } });
    v.answer(k, ok({ encryptionKey: b64(key) }));
    const [w] = v.calls({ method: 'streams.writeMulti', input: { ...stream, chunks: [b64(answerOf(publicKey))] } });
    v.answer(w, ok('done'));
    const [c] = v.calls({ method: 'streams.close', input: stream });
    v.answer(c, ok('done'));
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('health-check-node', "a health check of a host on Node.js that executes dynamic workflows names its Node.js version, the dynamic-workflow version and its World's spec version", check(false, { nodeVersion: '24.11.0', dynamicWorkflows: true, specVersion: 11 }));
    const [w] = v.calls({ method: 'streams.writeMulti', input: { ...stream, chunks: [b64(answerOf(undefined, '24.11.0', true, 11))] } });
    v.answer(w, ok('done'));
    const [c] = v.calls({ method: 'streams.close', input: stream });
    v.answer(c, ok('done'));
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('health-check-no-capabilities', 'a health check of a World that declares neither capabilities nor a spec version answers without capabilities and with the current spec version', check(false, {}, null));
    const [w] = v.calls({ method: 'streams.writeMulti', input: { ...stream, chunks: [b64(answerOf(undefined, undefined, false, SPEC_VERSION_CURRENT, null))] } });
    v.answer(w, ok('done'));
    const [c] = v.calls({ method: 'streams.close', input: stream });
    v.answer(c, ok('done'));
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const declared = { lockTicks: true, experimental_flag: false, inBandFence: true, hookRetention: { active: true } };
    const v = new Vector('health-check-declared-capabilities', 'a health check answers with the capabilities as the World declares them, in its order and with those the core does not know', check(false, {}, declared));
    const [w] = v.calls({ method: 'streams.writeMulti', input: { ...stream, chunks: [b64(answerOf(undefined, undefined, false, SPEC_VERSION_CURRENT, declared))] } });
    v.answer(w, ok('done'));
    const [c] = v.calls({ method: 'streams.close', input: stream });
    v.answer(c, ok('done'));
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('health-check-write-fails', 'a health check whose answer cannot be written is retried', check(false));
    const [w] = v.calls({ method: 'streams.writeMulti', input: { ...stream, chunks: [b64(answerOf())] } });
    v.answer(w, { err: { code: 'internal', message: 'down' } });
    v.done({ type: 'retry', message: 'streams.writeMulti failed: down', error: { code: 'internal', message: 'down' } }).write(SOURCE);
  }
}

// Lingering: a delivery with nothing left to run on a World that pushes its
// run's events stays for what the run waits on, as the SDK's
// lingerForExternalWork.
{
  const { orchestratorLingerUntil } = await import(`${SDK}/@workflow/core/dist/runtime/spec9/live-feed.js`);
  const LINGER_SOURCE = `${SPEC9} > lingerForExternalWork; runtime/spec9/live-feed.js > orchestratorLingerUntil`;
  // The inline cutoff of a delivery with the SDK's window and margin.
  const CAP = NOW + 120_000 - 60_000;
  const lingerUntil = (work, nextWaitAtMs, nowMs = NOW) => orchestratorLingerUntil({ work, nextWaitAtMs, nowMs, capMs: CAP }, {});
  const pushedStart = () => deliveryStart({ methods: PUSHED });

  // A background step's outcome another writer records ends the linger, and
  // the delivery replays it.
  {
    const [s] = idsOf('step');
    const v = new Vector('orchestrator-linger-step', "a delivery whose run waits on a background step lingers, and replays the step's outcome another writer records", pushedStart());
    eventSeq = 90;
    const log = [runCreated(), runStarted(), stepCreated(s, T0 + 60, STEP, false)];
    readHeld(v, {}, log, 3);
    v.replay(activation());
    v.command(schedule(), scheduled(s));
    v.replayed({ type: 'suspended' });
    const { untilMs } = lingerUntil('step', undefined);
    v.wait(untilMs);
    const completed = stepCompleted(s, '[9]', NOW + 300);
    v.pushed(NOW + 300, [completed]);
    v.lingerEnd('Lingering delivery resumed', 'step', 300);
    readAfter(v, [completed]);
    // The workflow the SDK holds takes the outcome.
    v.replay(resumed({ type: 'stepCompleted', at: NOW + 300, correlationId: s, output: val('[9]') }));
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 4, 3));
    v.answer(c, eventResult(event('run_completed', end.data, NOW + 300)));
    v.done({ type: 'ack' }, { lingered: { wait: 0, step: 300, hook: 0 } }).write(LINGER_SOURCE);
  }
  {
    const [s] = idsOf('step');
    const v = new Vector('orchestrator-cursor-rejected', "a cursor the World rejects reads the run's whole log", pushedStart());
    eventSeq = 90;
    const log = [runCreated(), runStarted(), stepCreated(s, T0 + 60, STEP, false)];
    readHeld(v, {}, log, 3);
    v.replay(activation());
    v.command(schedule(), scheduled(s));
    v.replayed({ type: 'suspended' });
    const { untilMs } = lingerUntil('step', undefined);
    v.wait(untilMs);
    const completed = stepCompleted(s, '[9]', NOW + 300);
    v.pushed(NOW + 300, [completed]);
    v.lingerEnd('Lingering delivery resumed', 'step', 300);
    const [after] = v.calls(call.listAfter('c1'));
    v.turn.actions.push({ type: 'timer', id: ++v.id, at: v.now + READ_TIMEOUT });
    v.answer(after, { err: { code: 'invalid_argument', message: 'invalid cursor' } });
    v.ofRun('warn', 'Event cursor was rejected; retrying with a full event reload.', {});
    read(v, {}, [...log, completed], 4, false);
    v.replay(resumed({ type: 'stepCompleted', at: NOW + 300, correlationId: s, output: val('[9]') }));
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 4, 4));
    v.answer(c, eventResult(event('run_completed', end.data, NOW + 300)));
    v.done({ type: 'ack' }, { lingered: { wait: 0, step: 300, hook: 0 } }).write('@workflow/core 5.13.2 runtime/helpers.js > loadWorkflowRunEvents (shouldRetryWithoutEventCursor)');
  }

  // The read of the log after another writer's event has the read deadline
  // of the SDK's loadAfter (readWithDeadline, 3 attempts, each twice as long
  // as the last): an attempt that runs out is abandoned with the SDK's
  // warning, its late answer dropped, and the read sent again; past the last
  // the delivery fails with the SDK's TIMEOUT error, to be delivered again.
  const LOAD_AFTER = '@workflow/core 5.13.2 runtime/spec9/delivery.js > loadAfter; runtime/spec9/read-deadline.js > readWithDeadline';
  const timedOut = (timeoutMs, attempt) => ({ level: 'warn', message: 'Event log read timed out', attributes: { workflowRunId: RUN_ID, read: 'Incremental event log read', timeoutMs, attempt, attempts: 3 } });
  for (const [file, title, attempts] of [
    ['orchestrator-read-after-timeout', "a read of the log after another writer's event that doesn't answer within the read deadline is sent again with twice the deadline, and its late answer dropped", 1],
    ['orchestrator-read-after-gives-up', "a read of the log after another writer's event whose three attempts run out of time fails the delivery, to be delivered again", 3],
  ]) {
    const [s] = idsOf('step');
    const v = new Vector(file, title, pushedStart());
    eventSeq = 90;
    const log = [runCreated(), runStarted(), stepCreated(s, T0 + 60, STEP, false)];
    readHeld(v, {}, log, 3);
    v.replay(activation());
    v.command(schedule(), scheduled(s));
    v.replayed({ type: 'suspended' });
    const { untilMs } = lingerUntil('step', undefined);
    v.wait(untilMs);
    const completed = stepCompleted(s, '[9]', NOW + 300);
    v.pushed(NOW + 300, [completed]);
    v.lingerEnd('Lingering delivery resumed', 'step', 300);
    const late = [];
    for (let attempt = 1; attempt <= attempts; attempt++) {
      if (attempt > 1) v.turn.actions.push({ type: 'cancelCall', id: late.at(-1) });
      const timeout = READ_TIMEOUT * 2 ** (attempt - 1);
      const [get] = v.calls(call.listAfter('c1'));
      const deadline = { type: 'timer', id: ++v.id, at: v.now + timeout };
      v.turn.actions.push(deadline);
      late.push(get);
      v.now = deadline.at;
      v.feed({ type: 'fired', id: deadline.id });
      v.log(timedOut(timeout, attempt));
    }
    if (attempts === 3) {
      v.turn.actions.push({ type: 'cancelCall', id: late[2] });
      const message = `Incremental event log read did not answer within ${READ_TIMEOUT * 4}ms (attempt 3 of 3)`;
      v.transient('WorkflowWorldError', message);
      v.done({ type: 'retry', message, error: { code: 'deadline_exceeded', message, sentinel: 'TIMEOUT', name: 'WorkflowWorldError' } }, { lingered: { wait: 0, step: 300, hook: 0 } }).write(LOAD_AFTER);
      continue;
    }
    v.turn.actions.push({ type: 'cancelCall', id: late[0] });
    const [list] = v.calls(call.listAfter('c1'));
    v.turn.actions.push({ type: 'timer', id: ++v.id, at: v.now + READ_TIMEOUT * 2 });
    // The abandoned attempt's answer comes late, and is dropped.
    v.answer(late[0], ok({ events: eventsPage({ data: [completed], cursor: 'c1+', hasMore: false }) }));
    v.answer(list, ok({ events: eventsPage({ data: [completed], cursor: 'c1+', hasMore: false }) }));
    v.replay(resumed({ type: 'stepCompleted', at: NOW + 300, correlationId: s, output: val('[9]') }));
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(end, 4, 3));
    v.answer(c, eventResult(event('run_completed', end.data, v.now)));
    v.done({ type: 'ack' }, { lingered: { wait: 0, step: 300, hook: 0 } }).write(LOAD_AFTER);
  }

  // A linger that finds nothing ends the delivery when its time is up.
  {
    const [s] = idsOf('step');
    const v = new Vector('orchestrator-linger-runs-out', 'a linger that finds no new work ends the delivery when its window is over', pushedStart());
    eventSeq = 92;
    read(v, {}, [runCreated(), runStarted(), stepCreated(s, T0 + 60, STEP, false)], 3);
    v.replay(activation());
    v.command(schedule(), scheduled(s));
    v.replayed({ type: 'suspended' });
    const { untilMs } = lingerUntil('step', undefined);
    v.wait(untilMs);
    v.woke(untilMs);
    v.lingerEnd('Lingering delivery found no new work', 'step', untilMs - NOW);
    v.done({ type: 'ack' }, { lingered: { wait: 0, step: untilMs - NOW, hook: 0 } }).write(LINGER_SOURCE);
  }

  // The push going down ends the linger.
  {
    const [s] = idsOf('step');
    const v = new Vector('orchestrator-linger-feed-down', "a linger ends when the World's push of the run's events goes down", pushedStart());
    eventSeq = 94;
    read(v, {}, [runCreated(), runStarted(), stepCreated(s, T0 + 60, STEP, false)], 3);
    v.replay(activation());
    v.command(schedule(), scheduled(s));
    v.replayed({ type: 'suspended' });
    v.wait(lingerUntil('step', undefined).untilMs);
    v.watched(NOW + 100, false);
    v.lingerEnd('Lingering delivery ended: live event feed went down', 'step', 100);
    v.done({ type: 'ack' }, { lingered: { wait: 0, step: 100, hook: 0 } }).write(`${LINGER_SOURCE} (live event feed went down)`);
  }

  // A wait due within the window is armed, then completed in the delivery.
  {
    const [w] = idsOf('wait');
    const resumeAt = NOW + 3_000;
    const v = new Vector('orchestrator-linger-wait', 'a delivery whose next wait is due within the wait window arms its timer, lingers until it is due and completes it', pushedStart());
    eventSeq = 96;
    const log = [runCreated(), runStarted(), waitCreated(w, resumeAt, MSG)];
    read(v, {}, log, 3);
    v.replay(activation());
    v.command(sleep(resumeAt), waitScheduled(w));
    v.replayed({ type: 'suspended' });
    const linger = lingerUntil(undefined, resumeAt);
    if (!linger.forWait) throw new Error('the linger is for the wait');
    queued(v, v.calls(timer(w, resumeAt)));
    // The delivery wakes when the wait falls due, within the linger.
    v.wait(Math.min(resumeAt, linger.untilMs));
    v.woke(resumeAt);
    v.lingerEnd('Lingering delivery resumed', 'wait', resumeAt - NOW);
    const done = newEvent('wait_completed', { resumeAt }, w);
    const [c] = v.calls(call.create(done, 3, 3));
    v.answer(c, eventResult(waitCompleted(w, resumeAt, resumeAt)));
    // The workflow the SDK holds takes the completion.
    v.replay(resumed({ type: 'waitCompleted', at: resumeAt, correlationId: w }));
    v.replayed({ type: 'completed', output: val('[1]') });
    const end = newEvent('run_completed', { output: b64('devl[1]') });
    const [e] = v.calls(call.create(end, 4, 4));
    v.answer(e, eventResult(event('run_completed', end.data, resumeAt)));
    v.done({ type: 'ack' }, { lingered: { wait: 3_000, step: 0, hook: 0 } }).write(`${LINGER_SOURCE} (forWait)`);
  }

  // No linger without the World's push.
  {
    const [s] = idsOf('step');
    const v = new Vector('orchestrator-linger-no-push', "a delivery on a World that doesn't push its run's events doesn't linger", deliveryStart());
    eventSeq = 98;
    read(v, {}, [runCreated(), runStarted(), stepCreated(s, T0 + 60, STEP, false)], 3);
    v.replay(activation());
    v.command(schedule(), scheduled(s));
    v.replayed({ type: 'suspended' });
    v.done({ type: 'ack' }).write(`${LINGER_SOURCE} (no events.subscribe)`);
  }
}

// The read deadline of the feed's poll, as the SDK's LiveLogFeed polls with
// readWithDeadline and one attempt.
{
  const READ_SOURCE = '@workflow/core 5.13.2 runtime/spec9/live-feed.js > LiveLogFeed.pollNow; runtime/spec9/read-deadline.js > readWithDeadline';
  const limits = { maxInlineSteps: 0, orchestratorPollInterval: 1_000, orchestratorFeedPollInterval: 1_000, orchestratorReadTimeout: 2_000 };
  const lingering = (name, title, extra = {}) => {
    const [s] = idsOf('step');
    const v = new Vector(name, title, deliveryStart({ methods: PUSHED, limits: { ...limits, ...extra } }));
    eventSeq = 100;
    read(v, {}, [runCreated(), runStarted(), stepCreated(s, T0 + 60, STEP, false)], 3);
    v.replay(activation());
    v.command(schedule(), scheduled(s));
    v.replayed({ type: 'suspended' });
    return v;
  };
  {
    const v = lingering('orchestrator-feed-poll-timeout', "a poll of the run's log that doesn't answer within the read deadline is abandoned, its late answer dropped, and the next poll armed at the poll interval");
    // The delivery lingers on the background step for the SDK's default.
    const until = NOW + 5_000;
    v.wait(until);
    const list = v.poll();
    v.pollTimedOut(list);
    // As the SDK's readWithDeadline warns of the attempt that ran out.
    v.log({ level: 'warn', message: 'Event log read timed out', attributes: { workflowRunId: RUN_ID, read: 'Live event feed poll', timeoutMs: 2_000, attempt: 1, attempts: 1 } });
    v.answer(list, ok({ events: eventsPage({ data: [] }) }));
    v.woke(until);
    v.lingerEnd('Lingering delivery found no new work', 'step', 5_000);
    v.done({ type: 'ack' }, { lingered: { wait: 0, step: 5_000, hook: 0 } }).write(READ_SOURCE);
  }
  {
    const v = lingering('orchestrator-feed-poll-no-deadline', "a poll of the run's log reads without a deadline when the limits turn it off", { orchestratorReadTimeout: 0 });
    const until = NOW + 5_000;
    v.wait(until);
    const list = v.poll();
    v.answer(list, ok({ events: eventsPage({ data: [] }) }));
    // Nothing new with the push up: the next poll backs off.
    v.armPoll(v.now + 2_000);
    v.woke(until);
    v.lingerEnd('Lingering delivery found no new work', 'step', 5_000);
    v.done({ type: 'ack' }, { lingered: { wait: 0, step: 5_000, hook: 0 } }).write(READ_SOURCE);
  }
}

// The warnings the SDK logs about a run's log before a replay, which the
// delivery reports for the host to log once per process by their keys.
{
  const [s] = idsOf('step');
  const boom = await stepErrorText(new Error('declined'));
  eventSeq = 110;
  const attempt = (n, at) => event('step_started', { stepName: STEP, attempt: n }, at, s);
  const retrying = (n, at) => event('step_retrying', { stepName: STEP, workflowName: WORKFLOW, attempt: n, error: b64('devl' + boom) }, at, s);
  const failed = event('step_failed', { stepName: STEP, workflowName: WORKFLOW, attempt: 3, error: b64('devl' + boom) }, T0 + 160, s);
  const log = [runCreated(), runStarted(), stepCreated(s), attempt(1, T0 + 70), retrying(1, T0 + 80), attempt(2, T0 + 100), retrying(2, T0 + 110), attempt(3, T0 + 150), failed];
  const maxEvents = 16;
  const limits = { maxInlineSteps: 0, maxEvents, repeatedStepWarningThreshold: 1, retryExhaustionWarningThreshold: 1 };
  // The step's retries, as the vector's registry declares them.
  const maxRetriesOf = (name) => (name === STEP ? 2 : undefined);
  if (scanRetryExhaustions(sdkEvents(log), undefined, maxRetriesOf).counts.get(STEP) !== 1) throw new Error('the step ran out of retries once');
  const messages = withEnv({ WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD: '1', WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD: '1' }, () => sdkWarnings(() => {
    maybeWarnApproachingEventLimit({ runId: RUN_ID, workflowName: WORKFLOW, eventCount: log.length, limit: maxEvents, isQuickJS: false });
    maybeWarnRepeatedSteps({ runId: RUN_ID, workflowName: WORKFLOW, events: sdkEvents(log), eventCount: () => log.length });
    // The step isn't registered in this process, so every failure after a
    // retry and a start counts, as the registered step's third attempt does.
    maybeWarnRepeatedRetryExhaustion({ runId: RUN_ID, workflowName: WORKFLOW, events: sdkEvents(log) });
  }));
  if (messages.length !== 3) throw new Error(`the SDK logs three warnings, not ${messages.length}`);
  const keys = [`events:${RUN_ID}:0.5`, `repeated:${RUN_ID}:${STEP}:1`, `retries:${RUN_ID}:${STEP}`];
  const v = new Vector('orchestrator-warnings', "a delivery reports the warnings the SDK logs about the run's log: the event limit near, a step repeated and a step out of retries; a host that runs the SDK's QuickJS VM gets the event-limit warning's remediation", deliveryStart({ limits, workflowVms: ['node', 'quickjs'] }));
  read(v, {}, log, 9);
  v.replay(activation({ type: 'stepFailed', at: T0 + 160, correlationId: s, error: val(boom) }));
  v.command(schedule(), scheduled(s));
  const thrown = await stepErrorText(new Error('order failed'));
  v.replayed({ type: 'failed', error: val(thrown) });
  const end = newEvent('run_failed', { error: b64('devl' + thrown), errorCode: 'USER_ERROR' });
  const [c] = v.calls(call.create(end, 9, 9));
  v.answer(c, eventResult(event('run_failed', end.data, NOW)));
  v.warned(...messages.map((warning, i) => once(keys[i], warning))).done({ type: 'ack' })
    .write('@workflow/core 5.13.2 runtime/event-limit-warning.js > maybeWarnApproachingEventLimit; runtime/repeated-step-warning.js > maybeWarnRepeatedSteps; runtime/retry-exhaustion-warning.js > maybeWarnRepeatedRetryExhaustion');
}

// A run on an engine the host doesn't run fails in its setup, out of
// band, before its workflow is looked up.
const VM_SOURCE = `${SPEC9} > useQuickJSVm, recordWorkflowSetupFailure; runtime/delivery.js > recordFatalRunError`;
// The SDK's `recordFatalRunError` log.
const setupFailed = (message) => ({ level: 'error', message: 'Fatal runtime error during workflow setup', attributes: { workflowRunId: RUN_ID, errorCode: 'RUNTIME_ERROR', error: message } });
{
  const message = 'Invalid executionContext.workflowVm value: "bogus". Expected one of: node, quickjs.';
  const v = new Vector('orchestrator-invalid-engine', "a run that records an engine no host runs fails in its setup", deliveryStart({ workflowVms: ['node', 'quickjs'], registry: { workflows: [], steps: [] } }));
  read(v, { executionContext: { workflowVm: 'bogus' } }, [runCreated(), runStarted()]);
  const data = { error: await runError(new errs.WorkflowRuntimeError(message)), errorCode: 'RUNTIME_ERROR' };
  const [c] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: { eventType: 'run_failed', data, specVersion: 9 } } });
  v.answer(c, eventResult(event('run_failed', data, NOW)));
  v.log(setupFailed(message)).done({ type: 'ack' }).write(VM_SOURCE);
}
{
  const message = 'Invalid WORKFLOW_VM value: "bogus". Expected one of: node, quickjs.';
  const input = runInput();
  const v = new Vector('orchestrator-invalid-engine-turbo', "a turbo delivery on a host whose WORKFLOW_VM names no engine fails the run it started, as a write of the SDK's current spec version", deliveryStart({ message: { runInput: input }, workflowVms: ['node', 'quickjs'], workflowVm: 'bogus' }));
  const [s, k] = v.startCalls(input);
  const started = slotEvent(2, 'run_started', undefined, T0 + 50);
  v.answer(s, ok({ event: { event: started, events: [], run: run(), allocated: 1 } })).answer(k, ok({ encryptionKey: null }));
  const error = b64(await ser.dehydrateRunError(noStack(new errs.WorkflowRuntimeError(message)), RUN_ID, undefined, globalThis, false));
  const data = { error, errorCode: 'RUNTIME_ERROR' };
  const [c] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: { eventType: 'run_failed', data, specVersion: 8 } } });
  v.answer(c, eventResult({ ...event('run_failed', data, NOW), specVersion: 8 }));
  v.log(setupFailed(message)).done({ type: 'ack' }).write(`${VM_SOURCE} (turbo: no run read, so the write's spec version is specVersionForRunWrite(undefined), uncompressed)`);
}

// A delivery restarts in place after a start conflict once: a second
// conflict is thrown, as restartAfterStartConflict refuses once
// startConflictRestarted is set, and the delivery is delivered again.
{
  const v = new Vector('orchestrator-start-conflict-twice', 'a run_started refused again after the delivery restarted for an earlier start fails the delivery, to be delivered again', deliveryStart({ meta: { requestId: 'req_1' } }));
  read(v, { status: 'pending' }, [runCreated()], 1);
  const [s] = v.calls(call.create(newEvent('run_started'), 1, 1));
  v.answer(s, err('run_already_started', 'run already started'));
  v.live(START_CONFLICT_RESTART, { workflowRunId: RUN_ID, turbo: false, code: 'RUN_ALREADY_STARTED', deliveryCount: 1, requestId: 'req_1' });
  readAgain(v, { status: 'pending' }, [runCreated()], 1);
  const [again] = v.calls(call.create(newEvent('run_started'), 1, 1));
  v.answer(again, err('run_already_started', 'run already started'));
  v.done({ type: 'retry', message: 'events.create failed (run_already_started): run already started', error: err('run_already_started', 'run already started').err }, { exitReason: 'start-conflict-restart' }).write(`${SPEC9} > restartAfterStartConflict (startConflictRestarted)`);
}

// A World that records an outcome written ahead at a time other than the
// occurredAt it was sent gave the workflow a Date.now() its replay never
// reproduces: as the SDK's run-ahead, the delivery stops it, the host runs
// no run-ahead for the World again (disableRunAheadFor), and the delivery
// continues in place from a fresh load.
{
  const [s1, s2] = idsOf('step', 'step');
  const v = new Vector('orchestrator-run-ahead-elsewhen', "a World that records an outcome written ahead at another time than its occurredAt stops the delivery's run-ahead, and the delivery continues in place from a fresh load", aheadStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true]], 2, 2);
  v.steps(runStep(s1, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  const done1 = newEvent('step_completed', { ...completedData('[1]'), ...latency({ events: log }) }, s1);
  const [b] = v.calls(call.batch([done1], 3, 3));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  // The next step's body starts while its start waits for the writer; with no
  // outcome, its span carries the latency it measures.
  const ahead1 = { eventType: 'step_completed', correlationId: s1, createdAt: NOW, occurredAt: NOW };
  v.startEarly(...spanLatency(runStep(s2, 1, NOW), latency({ events: [...log, createdEvents[s1], ahead1], retained: true })));
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s2, output: val('[2]') }));
  // The World records the outcome at its own time.
  const written1 = event('step_completed', done1.data, NOW + 1, s1);
  v.answer(b, batchResult([written1]));
  v.replayed({ type: 'completed', output: val('[1]') });
  const reason = 'the World does not record an in-band write at its occurredAt';
  v.startRefused(s2, 1);
  v.live('Run-ahead stopped before writing from a speculative state; continuing in place from a fresh load', { workflowRunId: RUN_ID, reason, runAheadRestarts: 1 });
  v.stopAhead();
  const reread = [...log, createdEvents[s1], written1];
  readInPlace(v, reread, 4);
  // The body that ran ahead of its start has no outcome. The fresh pass
  // replays from cold, and creates and runs the step again, ahead of nothing.
  v.replay(activation({ type: 'stepCompleted', at: NOW + 1, correlationId: s1, output: val('[1]') }));
  v.command(schedule(), scheduled(s1));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s2, true]], 4, 4);
  v.steps(runStep(s2, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[2]') });
  writeOutcome(v, newEvent('step_completed', { ...completedData('[2]'), ...latency({ events: reread }) }, s2), 5, 5);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s2, output: val('[2]') }));
  v.replayed({ type: 'completed', output: val('[1]') });
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [e] = v.calls(call.create(end, 6, 6));
  v.answer(e, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }, { exitReason: `run-ahead-restart:${reason}`, disableRunAhead: true }).write(`${RUN_AHEAD_SOURCE}; runtime/spec9/run-ahead.js > disableRunAheadFor`);
}

// While a hook the workflow waits on is unrecorded, an open inline step
// waits for the pass that delivers the hook's creation.
{
  const [s, [h, t]] = drawsOf('step', 'hook');
  const v = new Vector('orchestrator-hook-awaited-open-inline', "an inline step a stopped delivery left runs again only once the hook creation the workflow waits on is recorded", inlineStart());
  const log = [runCreated(), runStarted(), inlineStarted(s, T0 + 60)];
  read(v, {}, log, 3);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.command(createHook(), hookCreated(h, t));
  v.command({ type: 'awaitHookCreation', hookId: h }, { type: 'ok' });
  v.replayed({ type: 'suspended' });
  writeHook(v, newEvent('hook_created', { token: t, isWebhook: false }, h), 3, 3);
  v.replay(resumed(createdJob(h, NOW)));
  v.replayed({ type: 'suspended' });
  v.reran(s, 1);
  writeOutcome(v, newEvent('step_started', { stepName: STEP, attempt: 2 }, s), 4, 4);
  v.steps(runStep(s, 2, T0 + 60));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  writeOutcome(v, newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[9]') }, s), 5, 5);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
  completeRun(v, 6, 6);
  v.write(`${AWAIT_SOURCE}; ${INLINE_SOURCE} (runnableInline)`);
}

// The options the SDK's `createHook()` refuses, checked in its order: an
// empty token, a webhook's retention, the World's retention, a forced
// claim without a token, a forced webhook, and the World's forced claims.
{
  const [h] = drawsOf('hook!');
  const v = new Vector('orchestrator-hook-options', "the options createHook() refuses are rejected with the SDK's error, in its order, before the hook draws an ID", deliveryStart());
  read(v, {}, [runCreated(), runStarted()]);
  v.replay(activation());
  const retention = NOW + HOUR;
  v.command(createHook({ token: '' }), await sdkHookRejected('hook_token_empty', { token: '' }));
  v.command(createHook({ webhook: true, force: true, tokenRetentionUntil: retention, retentionOption: 'experimental_minRetention' }),
    await sdkHookRejected('webhook_retention', { isWebhook: true, experimental_force: true, experimental_minRetention: '1h' }, { option: 'experimental_minRetention' }));
  v.command(createHook({ force: true, tokenRetentionUntil: retention, retentionOption: 'experimental_minRetention' }),
    await sdkHookRejected('hook_retention_unsupported', { experimental_force: true, experimental_minRetention: '1h' }, { option: 'experimental_minRetention' }));
  v.command(createHook({ force: true }), await sdkHookRejected('hook_force_without_token', { experimental_force: true }));
  v.command(createHook({ token: 'order-1', webhook: true, force: true }), await sdkHookRejected('webhook_force', { token: 'order-1', isWebhook: true, experimental_force: true }));
  v.command(createHook({ token: 'order-1', force: true }), await sdkHookRejected('hook_force_unsupported', { token: 'order-1', experimental_force: true }));
  v.command(createHook({ token: 'order-1' }), hookCreated(h, 'order-1'));
  v.replayed({ type: 'suspended' });
  writeHook(v, newEvent('hook_created', { token: 'order-1', isWebhook: false }, h), 2, 2);
  v.parkRead().done({ type: 'ack' }).write(`${HOOK_SOURCE}; workflow/hook.js > createHook option checks`);
}

// A payload of the log that fails to decrypt fails the run with the SDK's
// `RuntimeDecryptionError`, which failRun records as `RUNTIME_ERROR`,
// rather than delivering the message again: the run's input, and a step's
// result its replay takes. Each is encrypted and the run has no key.
{
  const DECRYPT_SOURCE = `${SPEC9} > failRun; serialization/encryption.js > decrypt; classify-error.js > classifyRunError (RuntimeDecryptionError)`;
  const encrypted = b64(Buffer.concat([Buffer.from('encr'), Buffer.alloc(40, 7)]));
  const failure = new errs.RuntimeDecryptionError('Encrypted data encountered but no encryption key is available. Encryption is not configured or no key was provided for this run.');
  const errorCode = classifyRunError(failure);
  const failed = (v, eventCount, seqInBand) => {
    return failWith(v, failure, eventCount, seqInBand, errorCode);
  };
  {
    eventSeq = 90;
    const v = new Vector('orchestrator-input-undecryptable', "a run whose input fails to decrypt fails with a RuntimeDecryptionError", deliveryStart());
    read(v, {}, [event('run_created', { workflowName: WORKFLOW, input: encrypted }, T0), runStarted()]);
    v.pass('replay');
    await failed(v, 2, 2);
    v.write(DECRYPT_SOURCE);
  }
  {
    eventSeq = 90;
    const v = new Vector('orchestrator-result-undecryptable', "a run whose step result fails to decrypt fails with a RuntimeDecryptionError", deliveryStart());
    const completed = event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: encrypted }, T0 + 80, ids[0]);
    read(v, {}, [runCreated(), runStarted(), stepCreated(ids[0]), stepStarted(ids[0], T0 + 70), completed], 4);
    v.pass('replay');
    await failed(v, 5, 4);
    v.write(DECRYPT_SOURCE);
  }
  // An inline step's input fails only the attempt that reads it, as
  // executeStep hydrates it in the attempt: the attempt retries, and the
  // retry hands the step to a step delivery.
  {
    eventSeq = 90;
    const [s] = idsOf('step');
    const v = new Vector('orchestrator-inline-input-undecryptable', "an inline step whose input fails to decrypt fails its attempt with a RuntimeDecryptionError, not the run", inlineStart());
    const creation = createdEvents[s] = event('step_started', { stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: encrypted, inline: true }, T0 + 60, s);
    read(v, {}, [runCreated(), runStarted(), creation], 3);
    v.replay(activation());
    v.command(schedule(), scheduled(s));
    v.replayed({ type: 'suspended' });
    v.boundary();
    v.reran(s, 1);
    writeOutcome(v, newEvent('step_started', { stepName: STEP, attempt: 2 }, s), 3, 3);
    const error = b64('devl' + await stepErrorText(failure));
    writeOutcome(v, newEvent('step_retrying', { stepName: STEP, attempt: 2, error, retryAfter: NOW + 1000, creatorMessageId: MSG }, s), 4, 4);
    const { idempotencyKey, ...retained } = stepOpts(s);
    const handoff = queueCall({ runId: RUN_ID, runSpecVersion: 9, stepId: s, stepName: STEP, stepAttempt: 3, stepCreatedEventId: creation.eventId, stepInput: { input: encrypted }, runContext: runContext(run()) }, { idempotencyKey, ...delayUntil(NOW + 1000), ...retained });
    queued(v, v.calls(handoff));
    v.pass();
    v.done({ type: 'ack' }).write(`${INLINE_SOURCE}; runtime/spec9/step-executor.js > executeStep (hydrateStepArguments); serialization/encryption.js > decrypt`);
  }
}

// A log without the run's creation (a legacy run, or a World whose log
// starts later) replays with the input of the run, read with all its data.
{
  eventSeq = 95;
  const v = new Vector('orchestrator-input-from-run', "a log without the run's creation replays with the run's input, read with all its data", deliveryStart());
  read(v, {}, [runStarted()], 1);
  const [get] = v.calls({ method: 'runs.get', input: { runId: RUN_ID, resolveData: 'all' } });
  v.answer(get, ok({ run: run({ input: b64('devl' + INPUT) }) }));
  v.replay(activation());
  completeRun(v, 1, 1);
  v.write(`${SPEC9} (runInputValue: world.runs.get(runId, { resolveData: 'all' }).input when the log holds no isRunCreationEvent)`);
}

// A World may answer a write with references to its payloads rather than
// their bytes, which the host leaves out: the written event takes the
// payloads the write sent, as the SDK's in-band writer answers a write
// (withWrittenEventData).
{
  eventSeq = 100;
  const [s] = idsOf('step');
  const v = new Vector('orchestrator-written-payloads', "a write answered without its payloads takes the payloads it sent, and the workflow replays them", inlineStart());
  const log = [runCreated(), runStarted()];
  read(v, {}, log);
  v.replay(activation());
  v.command(schedule(), scheduled(s));
  v.replayed({ type: 'suspended' });
  const startEvent = newEvent('step_started', { stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + STEP_INPUT), inline: true }, s);
  const [b] = v.calls(call.batch([startEvent], 2, 2));
  const { input: _input, ...startedData } = startEvent.data;
  createdEvents[s] = event('step_started', startEvent.data, NOW, s);
  v.answer(b, eventResult(event('step_started', startedData, NOW, s)));
  v.steps(runStep(s, 1, NOW));
  stepOutcome(v, { type: 'completed', output: val('[9]') });
  const completed = newEvent('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[9]'), ...latency({ events: log }) }, s);
  const [c] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: completed, options: { eventCount: 3, inBand: true, expectedSeqInBand: 3 } } });
  const { result: _result, ...answered } = completed.data;
  v.answer(c, eventResult(event('step_completed', answered, NOW, s)));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s, output: val('[9]') }));
  completeRun(v, 4, 4);
  v.write(`${SPEC9} in-band-writer.js > withWrittenEventData`);
}

// A message stamped with this spec past the most deliveries fails its run
// from the log and key alone, without reading the run: the parent is taken
// from the run the write answers with, or read when it answers none.
for (const [file, title, answersRun] of [
  ['orchestrator-max-deliveries-stamped', "a message stamped with this spec past the most deliveries fails its run from its log and key, without reading the run", true],
  ['orchestrator-max-deliveries-stamped-unanswered', "a message stamped with this spec past the most deliveries reads its run for the parent when the failure is answered without it", false],
]) {
  eventSeq = 110;
  const v = new Vector(file, title, deliveryStart({ meta: { attempt: 49, deliveryCount: 49 }, message: { runSpecVersion: 9 } }));
  const [list, k] = v.calls(call.list(), call.key());
  v.answer(list, ok({ events: eventsPage({ data: [runCreated(), runStarted()], seqInBand: 2 }) })).answer(k, ok({ encryptionKey: null }));
  const end = newEvent('run_failed', { error: await runError(new errs.FatalError('Workflow exceeded maximum queue deliveries (49/48)')), errorCode: 'MAX_DELIVERIES_EXCEEDED' });
  const [c] = v.calls(call.create(end, 2, 2));
  const failed = event('run_failed', end.data, NOW);
  v.answer(c, answersRun ? ok({ event: { event: failed, run: run({ status: 'failed' }), allocated: 1 } }) : eventResult(failed));
  if (!answersRun) {
    const [get] = v.calls(call.runsGet());
    v.answer(get, ok({ run: run({ status: 'failed' }) }));
  }
  v.maxDeliveries(49, 48).done({ type: 'ack' }).write('@workflow/core 5.13.2 runtime.js > max delivery check; runtime/run-spec-routing.js > resolveRunSpec (stamped); runtime/spec9/delivery.js > writeMaxDeliveriesFailure; runtime/child-run-completion-notify.js > notifyParentOfRunCompletion');
}

// What the process remembers of a run ends a delivery with nothing to do
// before it reads the run (`runtime/spec9/consumed-position.js`).
{
  const NOOP = '@workflow/core 5.13.2 runtime/spec9/delivery.js > isNoopDelivery; runtime/spec9/consumed-position.js';
  const [w] = idsOf('wait');
  const wake = (memory, fields = {}) => deliveryStart({ ...fields, memory, meta: { messageId: 'msg_2', ...fields.meta } });
  const tailRead = { method: 'events.list', input: { runId: RUN_ID, pagination: { limit: 1, sortOrder: 'desc' }, resolveData: 'none' } };
  const slotRun = () => slotted([runCreated(), runStarted()]);
  // The tail read, answered with the log's last event.
  const tail = (v, last) => {
    const [list] = v.calls(tailRead);
    v.answer(list, ok({ events: eventsPage({ data: [last], hasMore: true, cursor: 'c1' }) }));
  };
  const noop = (v, reason) => Object.assign(v.attributes, { 'workflow.noop_delivery': true, 'workflow.noop_delivery.reason': reason });
  const upToDate = (v, tailSlot) => {
    noop(v, 'tail');
    return v.log({ level: 'debug', message: 'Nothing new since the last consumed position; acknowledging without a replay', attributes: { workflowRunId: RUN_ID, tailSlot } });
  };
  // A delivery that replays the run to a wait due at `resumeAt`.
  const waits = (v, log, resumeAt) => {
    read(v, {}, log, log.length);
    v.replay(activation());
    v.command(sleep(resumeAt), waitScheduled(w));
    v.replayed({ type: 'suspended' });
  };
  const waiting = (resumeAt) => slotted([runCreated(), runStarted(), waitCreated(w, resumeAt, MSG)]);
  {
    const v = new Vector('orchestrator-noop-terminal', 'a wake of a run the process saw end is acknowledged without a read', wake({ consumed: { slot: 0, terminal: true } }, { meta: { deliveryCount: 2 } }));
    noop(v, 'terminal');
    v.log({ level: 'debug', message: 'Run already ended in this process; acknowledging without a read', attributes: { workflowRunId: RUN_ID } });
    v.done({ type: 'ack' }).write(NOOP);
  }
  {
    const v = new Vector('orchestrator-noop-tail', 'a wake that finds the log at the recorded position is acknowledged after one read', wake({ consumed: { slot: 3, nextTimerAt: NOW + HOUR } }));
    tail(v, waiting(NOW + HOUR).at(-1));
    upToDate(v, 3).done({ type: 'ack' }).write(NOOP);
  }
  {
    const v = new Vector('orchestrator-noop-completed-wait', 'the timer of a wait the process completed is acknowledged after one read', wake({ consumed: { slot: 4 }, completedWaits: [w] }, { message: { waitContinuation: { correlationId: w } } }));
    tail(v, slotted([runCreated(), runStarted(), waitCreated(w, NOW, MSG), waitCompleted(w, NOW, NOW)]).at(-1));
    upToDate(v, 4).done({ type: 'ack' }).write(`${NOOP} > isCompletedWaitTimer`);
  }
  {
    const v = new Vector('orchestrator-noop-swept', "a coalesced re-run of an invocation that sent its messages again takes the check", wake({ consumed: { slot: 3 }, invocation: { messageId: 'msg_2', startedAt: NOW - 5, sent: [ids[0]] } }, { meta: { deliveryCount: 2, invocationStartedAt: NOW - 5 } }));
    tail(v, slotted([runCreated(), runStarted(), stepCreated(ids[0])]).at(-1));
    upToDate(v, 3).done({ type: 'ack' }).write(`${NOOP}; runtime/spec9/creator-rules.js > invocationResends`);
  }
  {
    const v = new Vector('orchestrator-noop-tail-moved', 'a wake that finds a new event replays the run and records its new position', wake({ consumed: { slot: 2 } }));
    const log = waiting(NOW + HOUR);
    tail(v, log.at(-1));
    waits(v, log, NOW + HOUR);
    v.done({ type: 'ack' }).write(NOOP);
  }
  {
    const v = new Vector('orchestrator-noop-timer-due', 'a wake after the recorded timer is due replays the run', wake({ consumed: { slot: 3, nextTimerAt: NOW - 1 } }));
    const log = waiting(NOW - 1);
    tail(v, log.at(-1));
    read(v, {}, log, 3);
    const done = newEvent('wait_completed', { resumeAt: NOW - 1 }, w);
    const [c] = v.calls(call.create(done, 3, 3));
    v.answer(c, eventResult({ ...waitCompleted(w, NOW - 1, NOW), eventId: slotOf(4) }));
    v.replay(activation({ type: 'waitCompleted', at: NOW, correlationId: w }));
    v.command(sleep(NOW - 1), waitScheduled(w));
    completeRun(v, 4, 4);
    v.write(NOOP);
  }
  {
    const v = new Vector('orchestrator-noop-skipped', 'a wake that names an event past the recorded position replays without reading the tail', wake({ consumed: { slot: 2 } }, { message: { wakeEventId: slotOf(3) } }));
    v.attributes['workflow.noop_check_skipped'] = true;
    waits(v, waiting(NOW + HOUR), NOW + HOUR);
    v.done({ type: 'ack' }).write(`${NOOP} > isAboveConsumedPosition`);
  }
  {
    const v = new Vector('orchestrator-noop-superseded', 'a delivery the fence refuses forgets the recorded position', wake({ consumed: { slot: 1 } }));
    tail(v, slotRun().at(-1));
    read(v, {}, slotRun());
    v.replay(activation());
    v.command(schedule(), scheduled(ids[0]));
    v.replayed({ type: 'suspended' });
    const [b] = v.calls(call.batch([newEvent('step_created', { ...stepCreatedData(), creatorMessageId: 'msg_2' }, ids[0])], 2, 2));
    v.answer(b, err('in_band_superseded', 'in-band count 2 is behind 3'));
    v.done({ type: 'redeliver', after: 1000 }, { exitReason: 'superseded:in-band count 2 is behind 3' }).write(`${NOOP} > forgetConsumedPosition`);
  }
  // A redelivery sends again a step's message whose creation is young, and
  // leaves alone one past the age bound, once per invocation.
  {
    const meta = { messageId: 'msg_2', deliveryCount: 2, invocationStartedAt: NOW - 5 };
    const v = new Vector('orchestrator-resend-too-old', "a redelivery leaves alone a step whose message may no longer be deduplicated, and remembers both for its invocation's re-runs", deliveryStart({ meta }));
    const log = slotted([runCreated(), runStarted(), stepCreated(ids[0], NOW - 23 * HOUR), stepCreated(ids[1], NOW - 23 * HOUR + 1)]);
    for (const e of log.slice(2)) createdEvents[e.correlationId] = e;
    read(v, {}, log, 4);
    v.replay(activation());
    v.command(schedule(), scheduled(ids[0]));
    v.command(schedule(), scheduled(ids[1]));
    v.replayed({ type: 'suspended' });
    queue(v, [stepMessage(ids[1], { resent: true, createdAt: NOW - 23 * HOUR + 1 })]);
    v.tooOld = 1;
    v.info('Not re-sending step messages whose last send is past the re-send age bound', { workflowRunId: RUN_ID, correlationIds: [ids[0]], count: 1 });
    v.done({ type: 'ack' }, { memory: { consumed: { slot: 4 }, invocation: { messageId: 'msg_2', startedAt: NOW - 5, sent: [ids[1]], tooOld: [ids[0]] } } }).write('@workflow/core 5.13.2 runtime/spec9/creator-rules.js > stepsToReenqueue, invocationResends');
  }
}

// An outcome made while a write on the awaited path is unanswered goes
// behind that write, whose event its mark then names: the workflow takes
// that event first, and a mark made earlier could not name it.
{
  const executionContext = { workflowVm: 'node', allowSpeculativeDecisions: true };
  const [[h, t], s1, s2] = drawsOf('hook', 'step', 'step');
  const v = new Vector('orchestrator-outcome-behind-awaited-write', 'under speculative decisions, an outcome made while an awaited write is unanswered goes behind that write, and its mark names it', aheadStart({ capabilities: { batchOutcomeBarrier: true, consumedThrough: true } }));
  v.speculative = true;
  const before = [runCreated(), runStarted(), hookCreatedEvent(h, { token: t })];
  read(v, { executionContext }, before, 3);
  v.replay(activation(createdJob(h)));
  v.command(createHook(), hookCreated(h, t));
  v.command(schedule(), scheduled(s1));
  v.command(schedule(), scheduled(s2));
  v.replayed({ type: 'suspended' });
  declareInline(v, [[s1, true], [s2, true]], 3, 3);
  v.steps([...runStep(s1, 1, NOW), ...runStep(s2, 1, NOW)]);
  // The first step's body wrote to its own run, so its outcome is awaited.
  v.feed({ type: 'stepDone', stepId: s1, outcome: { type: 'completed', output: val('[8]') }, wroteToRun: true });
  const first = newEvent('step_completed', completedData('[8]'), s1);
  const [c] = v.calls(call.create(first, 5, 5));
  v.feed({ type: 'stepDone', stepId: s2, outcome: { type: 'completed', output: val('[9]') } });
  v.answer(c, eventResult(event('step_completed', first.data, NOW, s1)));
  const second = { ...newEvent('step_completed', completedData('[9]'), s2), consumedThrough: 6 };
  const [d] = v.calls(call.batch([second], 6, 6));
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[8]') }, { type: 'stepCompleted', at: NOW, correlationId: s2, output: val('[9]') }));
  v.replayed({ type: 'completed', output: val('[1]') });
  v.answer(d, batchResult([{ ...event('step_completed', second.data, NOW, s2), consumedThrough: 6 }]));
  const end = newEvent('run_completed', { output: b64('devl[1]') });
  const [e] = v.calls(call.create(end, 7, 7));
  v.answer(e, eventResult(event('run_completed', end.data, NOW)));
  v.done({ type: 'ack' }).write(`${RUN_AHEAD_SOURCE}; runtime/spec9/delivery.js > awaitedWritesInFlight`);
}

// Another writer's event has the delivery read the log's tail while its
// inline steps run. The read goes out beside its writes, and an attempt that
// returns while it is out is written at once, as the SDK's bodies write
// their own outcomes, rather than once the read answered.
{
  const source = `${RUN_AHEAD_SOURCE}; runtime/spec9/delivery.js > loadAfter, foldReadIntoLog; runtime/spec9/speculative-placement.js > foldReadEvents`;
  const executionContext = { workflowVm: 'node', allowSpeculativeDecisions: true };
  const at = NOW + 10;
  const placed = (slot, e) => ({ ...e, eventId: slotOf(slot) });
  const payload = (h, t, value, slot) => placed(slot, hookReceived(h, t, value, NOW + 5));
  // The steps start at slots 4 on, and the hook's payload lands above them.
  const reading = (name, description, steps, [h, t]) => {
    const v = new Vector(name, description, aheadStart({ methods: PUSHED, capabilities: { batchOutcomeBarrier: true, consumedThrough: true } }));
    v.speculative = true;
    const before = slotted([runCreated(), runStarted(), hookCreatedEvent(h, { token: t })]);
    readHeld(v, { executionContext }, before, 3);
    v.replay(activation(createdJob(h)));
    v.command(createHook(), hookCreated(h, t));
    steps.forEach((s) => v.command(schedule(), scheduled(s)));
    v.replayed({ type: 'suspended' });
    const starts = steps.map((s) => ({ ...newEvent('step_started', inlineStartedData(), s), consumedThrough: 3 }));
    const [b] = v.calls(call.batch(starts, 3, 3));
    const started = steps.map((s, i) => ({ ...placed(4 + i, inlineStarted(s)), consumedThrough: 3 }));
    v.steps(steps.flatMap((s) => runStep(s, 1, NOW)));
    v.answer(b, batchResult(started));
    const landed = payload(h, t, '[5]', 4 + steps.length);
    v.pushed(at, [...started, landed]);
    const [list] = v.calls(call.listAfter('c1'));
    v.turn.actions.push({ type: 'timer', id: ++v.id, at: at + READ_TIMEOUT });
    return { v, list, started, landed };
  };
  const tail = (v, list, events) => v.answer(list, ok({ events: eventsPage({ data: events, cursor: 'c2', hasMore: false }) }));
  // The workflow goes on with the jobs, `ahead` naming the steps whose
  // outcomes it took before they were written.
  const takes = (v, ahead, ...jobs) => {
    ahead.forEach((s) => v.taken.add(s));
    v.turn.actions.push({ type: 'replay', jobs: resumed(...jobs) });
    v.pass('retained');
  };
  const outcome = (s, value, mark) => ({ ...newEvent('step_completed', completedData(value), s), ...(mark ? { consumedThrough: mark } : {}) });
  const completed = (s, value, time = at) => ({ type: 'stepCompleted', at: time, correlationId: s, output: val(value) });
  const received = (h, value) => ({ type: 'hookReceived', at: NOW + 5, hookId: h, payload: val(value) });
  const end = (v, eventCount, seqInBand) => {
    const done = newEvent('run_completed', { output: b64('devl[1]') });
    const [c] = v.calls(call.create(done, eventCount, seqInBand));
    v.answer(c, eventResult(placed(eventCount + 1, event('run_completed', done.data, at))));
    v.done({ type: 'ack' }).write(source);
  };
  {
    const [hook, s] = drawsOf('hook', 'step');
    const { v, list, started, landed } = reading('orchestrator-outcome-ahead-beside-read', "an outcome made while the log's tail is read is written ahead at once, above the event the World pushed, and the workflow takes it before that event", [s], hook);
    v.stepDone(s, { type: 'completed', output: val('[9]') });
    const done = writtenAhead(outcome(s, '[9]', 4), at);
    const [c] = v.calls(call.batch([done], 4, 4));
    tail(v, list, [...started, landed]);
    takes(v, [s], completed(s, '[9]'), received(hook[0], '[5]'));
    v.replayed({ type: 'completed', output: val('[1]') });
    v.answer(c, ok({ event: { event: { ...placed(6, event('step_completed', done.data, at, s)), occurredAt: at, consumedThrough: 4 }, events: [landed], allocated: 1 } }));
    end(v, 6, 5);
  }
  {
    const [hook, s] = drawsOf('hook', 'step');
    const { v, list, started, landed } = reading('orchestrator-outcome-awaited-beside-read', "an awaited outcome made while the log's tail is read is written at once, and the workflow goes on once both are answered", [s], hook);
    v.feed({ type: 'stepDone', stepId: s, outcome: { type: 'completed', output: val('[9]') }, wroteToRun: true });
    const done = outcome(s, '[9]');
    const [c] = v.calls(call.create(done, 4, 4));
    tail(v, list, [...started, landed]);
    v.answer(c, ok({ event: { event: placed(6, event('step_completed', done.data, at, s)), events: [landed], allocated: 1 } }));
    takes(v, [], received(hook[0], '[5]'), completed(s, '[9]'));
    v.replayed({ type: 'completed', output: val('[1]') });
    end(v, 6, 5);
  }
  {
    const [hook, s] = drawsOf('hook', 'step');
    const { v, list, started, landed } = reading('orchestrator-read-displaces-outcome', "a read that finds another writer's event where an outcome was written ahead has the workflow wait for that write, and take the log its answer leaves", [s], hook);
    v.stepDone(s, { type: 'completed', output: val('[9]') });
    const done = writtenAhead(outcome(s, '[9]', 4), at);
    const [c] = v.calls(call.batch([done], 4, 4));
    const other = payload(...hook, '[6]', 6);
    tail(v, list, [...started, landed, other]);
    v.answer(c, ok({ event: { event: { ...placed(7, event('step_completed', done.data, at, s)), occurredAt: at, consumedThrough: 4 }, events: [landed, other], allocated: 1 } }));
    v.runAhead = { 'workflow.run_ahead.repairs': 1, 'workflow.run_ahead.repairs.read': 1, 'workflow.run_ahead.repairs_retained': 1 };
    v.log({ level: 'debug', message: 'Run-ahead repaired', attributes: { workflowRunId: RUN_ID, rebased: true, writes: 1, readLog: false } });
    takes(v, [s], completed(s, '[9]'), received(hook[0], '[5]'), received(hook[0], '[6]'));
    v.replayed({ type: 'completed', output: val('[1]') });
    end(v, 7, 5);
  }
  {
    const [hook, s1, s2] = drawsOf('hook', 'step', 'step');
    const { v, list, started, landed } = reading('orchestrator-read-leaves-own-write', "a read that brings an outcome before its write is answered leaves it to the answer, and the next read starts where that one did", [s1, s2], hook);
    v.stepDone(s1, { type: 'completed', output: val('[8]') });
    const first = writtenAhead(outcome(s1, '[8]', 5), at);
    const [c] = v.calls(call.batch([first], 5, 5));
    const written1 = { ...placed(7, event('step_completed', first.data, at, s1)), occurredAt: at, consumedThrough: 5 };
    tail(v, list, [...started, landed, written1]);
    takes(v, [s1], completed(s1, '[8]'), received(hook[0], '[5]'));
    v.replayed({ type: 'suspended' });
    // The answer leaves the payload out, so the log is read before the next
    // pass, once there is something to act on.
    v.answer(c, ok({ event: { event: written1, hasMore: true, allocated: 1 } }));
    v.stepDone(s2, { type: 'completed', output: val('[9]') });
    const second = writtenAhead(outcome(s2, '[9]', 7), at);
    // The read is asked for first and sent behind the write.
    const id = v.id;
    v.id += 2;
    const [d] = v.calls(call.batch([second], 7, 6));
    v.id = id;
    const [again] = v.calls(call.listAfter('c1'));
    v.turn.actions.push({ type: 'timer', id: ++v.id, at: at + READ_TIMEOUT });
    v.id++;
    tail(v, again, [...started, landed, written1]);
    takes(v, [s1, s2], completed(s2, '[9]'));
    v.replayed({ type: 'completed', output: val('[1]') });
    v.answer(d, ok({ event: { event: { ...placed(8, event('step_completed', second.data, at, s2)), occurredAt: at, consumedThrough: 7 }, allocated: 1 } }));
    end(v, 8, 7);
  }
}

// The key comes before the answer to a turbo delivery's run_started, so the
// workflow runs beside it. The host then feeds what the workflow asked for
// and that answer together: the run has started when the step does, whose
// attempt waits for nothing, while the turn still says that it started.
{
  const [s1] = idsOf('step');
  const input = runInput();
  const v = new Vector('orchestrator-turbo-start-answered-with-replay', "a step a turbo delivery's workflow asks for in the feed that answers its run_started does not await the start", inlineStart({ message: { runInput: input } }));
  const [s, k] = v.startCalls(input);
  const created = slotEvent(1, 'run_created', creationData(input), T0);
  const started = slotEvent(2, 'run_started', undefined, T0 + 50);
  v.answer(k, ok({ encryptionKey: null }));
  // The workflow's clock starts at the host's until the World answers.
  const [start] = activation();
  v.replay([{ ...start, run: { ...start.run, startedAt: NOW } }]);
  v.command(schedule(), scheduled(s1));
  v.replayed({ type: 'suspended' });
  const answer = { type: 'worldResult', id: s, result: ok({ event: { event: started, events: [], run: run(), allocated: 1 } }) };
  v.script.at(-1).feed.answers.push(answer);
  v.know(answer);
  const [b1] = v.calls(call.batch([newEvent('step_started', inlineStartedData(), s1)], 2, 2));
  v.turn.actions.push({ type: 'runStarted' });
  const telemetry = latency({ events: [created, started], runStartedAt: NOW, turbo: true });
  v.steps(spanLatency(runStep(s1, 1, NOW), telemetry));
  v.answer(b1, batchResult([inlineStarted(s1)]));
  stepOutcome(v, { type: 'completed', output: val('[1]') });
  writeOutcome(v, newEvent('step_completed', { ...completedData('[1]'), ...telemetry }, s1), 3, 3);
  v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
  completeRun(v, 4, 4);
  v.write(`${INLINE_SOURCE} (turbo, runReadyBarrier)`);
}

// The disposals of a run's end: as the SDK's terminal drain, the run writes
// the release of a hook whose token is retained, before its end, and leaves
// the others to it. The start hook's retention is on its run's creation, or
// on a later source of the start hook that records one.
{
  const startId = `hook_${RUN_ID.slice('wrun_'.length)}`;
  const [h] = drawsOf('hook!');
  const token = 'order-1';
  const until = NOW + HOUR;
  const DRAIN = `${HOOK_SOURCE} (terminalDrain); runtime/start-hook-binding.js > resolveRunStartHook`;
  const created = (startHook) => event('run_created', { workflowName: WORKFLOW, input: b64('devl' + INPUT), startHook }, T0);
  const finish = async (v, count, failed = false) => {
    const thrown = failed ? await stepErrorText(new Error('order failed')) : undefined;
    const end = failed ? newEvent('run_failed', { error: b64('devl' + thrown), errorCode: 'USER_ERROR' }) : newEvent('run_completed', { output: b64('devl[1]') });
    v.replayed(failed ? { type: 'failed', error: val(thrown) } : { type: 'completed', output: val('[1]') });
    return () => {
      const [c] = v.calls(call.create(end, count, count));
      v.answer(c, eventResult(event(end.eventType, end.data, NOW)));
      v.done({ type: 'ack' }).write(DRAIN);
    };
  };
  for (const [file, name, startHook, runFields, failed, written] of [
    ['orchestrator-hook-start-disposed-at-end', "a start hook with a retention, disposed as its run completes, is released before the run ends", { token, tokenRetentionUntil: until }, {}, false, true],
    ['orchestrator-hook-start-disposed-at-failure', "a start hook with a retention, disposed as its run fails, is released before the run ends", { token, tokenRetentionUntil: until }, {}, true, true],
    ['orchestrator-hook-start-disposed-run-retention', "a start hook whose retention only the run records is released before the run ends", { token }, { startHook: { token, tokenRetentionUntil: until } }, false, true],
    ['orchestrator-hook-start-disposed-unretained', "a start hook without a retention, disposed as its run completes, is left to the run's end", { token }, {}, false, false],
  ]) {
    const v = new Vector(file, name, deliveryStart({ capabilities: { hookRetention: { active: true } } }));
    read(v, runFields, [created(startHook), hookReceived(startId, token, '[5]', T0 + 30), runStarted()], 3);
    v.replay(activation({ type: 'hookReceived', at: T0 + 30, hookId: startId, payload: val('[5]') }));
    v.command(createHook({ token }), hookCreated(startId, token));
    v.command({ type: 'disposeHook', hookId: startId }, { type: 'ok' });
    const end = await finish(v, written ? 4 : 3, failed);
    if (written) writeHook(v, newEvent('hook_disposed', { token }, startId), 3, 3);
    end();
  }
  // An ordinary hook the log holds.
  for (const failed of [false, true]) {
    const v = new Vector(`orchestrator-hook-disposed-at-${failed ? 'failure' : 'end'}`, `a recorded hook with a retention, disposed as its run ${failed ? 'fails' : 'completes'}, is released before the run ends`, deliveryStart({ capabilities: { hookRetention: { active: true } } }));
    read(v, {}, [runCreated(), runStarted(), hookCreatedEvent(h, { token, tokenRetentionUntil: until }), hookReceived(h, token, '[5]', T0 + 70)], 4);
    v.replay(activation(createdJob(h), { type: 'hookReceived', at: T0 + 70, hookId: h, payload: val('[5]') }));
    v.command(createHook({ token, tokenRetentionUntil: until }), hookCreated(h, token));
    v.command({ type: 'disposeHook', hookId: h }, { type: 'ok' });
    const end = await finish(v, 5, failed);
    writeHook(v, newEvent('hook_disposed', { token }, h), 4, 4);
    end();
  }
  // The SDK's QuickJS VM lists only the disposals the run's end needs
  // (`drainOperations`), so the core writes each.
  {
    const v = new Vector('orchestrator-hook-start-disposed-quickjs', "the disposals a QuickJS workflow lists as it completes are released before the run ends, its start hook's too", deliveryStart({ workflowVms: ['node', 'quickjs'], capabilities: { hookRetention: { active: true } } }));
    const runFields = { executionContext: { workflowVm: 'quickjs' } };
    const log = [created({ token, tokenRetentionUntil: until }), hookReceived(startId, token, '[5]', T0 + 30), runStarted()];
    read(v, runFields, log, 3);
    v.turn.actions.push({ type: 'sandboxReplay', engine: 'quickjs', run: run(runFields), events: log });
    v.feed({ type: 'sandboxReplayed', result: { type: 'completed', output: val('[1]'), operations: [{ type: 'hookDispose', correlationId: startId, token, hasCreatedEvent: false }] } });
    vmReturned(v, 3, 'completed');
    vmCompleted(v);
    writeHook(v, newEvent('hook_disposed', { token }, startId), 3, 3);
    const data = { output: b64('devl[1]') };
    const [c] = v.calls(call.create(newEvent('run_completed', data), 4, 4));
    v.answer(c, eventResult(event('run_completed', data, NOW)));
    v.done({ type: 'ack' }).write('@workflow/core 5.13.2 runtime/quickjs-runtime.js > drainOperations; runtime/quickjs-pending-ops.js > processHookDisposeOp');
  }
}

// A rate limit call the workflow made from an outcome that waits behind a
// write in flight goes out in that outcome's batch, on a World that decides
// rate events in a batch and commits nothing behind an outcome it refuses.
// On another World it waits for the outcome's answer.
{
  const RATE_SOURCE = '@workflow/core 5.13.2 runtime/spec9/in-band-writer.js > InBandWriter (writeRate, sendGroup)';
  const rateEvent = (r) => callEvent('rate_created', rateData, r, 10);
  const acquired = (r) => event('rate_acquired', { key: 'api', limit: 5, periodMs: 60_000, expiresAt: NOW + HOUR }, NOW, r);
  // The delivery up to the rate limit call: the first step's outcome is on
  // the wire, and the second's start and outcome wait behind it.
  const upToCall = (file, name, barrier) => {
    const [s1, s2, r] = idsOf('step', 'step', 'rate');
    const v = new Vector(file, name, aheadStart({ capabilities: { rateEventsInBatch: true, batchOutcomeBarrier: barrier } }));
    const log = [runCreated(), runStarted()];
    read(v, R11, log);
    v.replay(activation());
    v.command(schedule(), scheduled(s1));
    v.replayed({ type: 'suspended' });
    declareInline(v, [[s1, true]], 2, 2);
    v.steps(runStep(s1, 1, NOW));
    stepOutcome(v, { type: 'completed', output: val('[1]') });
    const done1 = newEvent('step_completed', { ...completedData('[1]'), ...latency({ events: log }) }, s1);
    const [a] = v.calls(call.batch([done1], 3, 3));
    v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s1, output: val('[1]') }));
    v.command(schedule(), scheduled(s2));
    v.replayed({ type: 'suspended' });
    const ahead1 = { eventType: 'step_completed', correlationId: s1, createdAt: NOW, occurredAt: NOW };
    const telemetry2 = latency({ events: [...log, createdEvents[s1], ahead1], retained: true });
    v.startEarly(...runStep(s2, 1, NOW));
    stepOutcome(v, { type: 'completed', output: val('[2]') });
    v.replay(resumed({ type: 'stepCompleted', at: NOW, correlationId: s2, output: val('[2]') }));
    v.command(rateCall, { type: 'rateScheduled', rateId: r });
    v.replayed({ type: 'suspended' });
    v.answer(a, batchResult([event('step_completed', done1.data, NOW, s1)]));
    const start2 = writtenAhead(newEvent('step_started', inlineStartedData(), s2));
    const done2 = writtenAhead(newEvent('step_completed', { ...completedData('[2]'), ...telemetry2 }, s2));
    return { v, s2, r, start2, done2 };
  };
  const goesOn = (v, r) => {
    v.replay(resumed({ type: 'rateAcquired', at: NOW, rateId: r }));
    completeRun(v, 7, 7);
    v.write(RATE_SOURCE);
  };
  {
    const { v, s2, r, start2, done2 } = upToCall('orchestrator-rate-behind-outcome', "a rate limit call made from an outcome that waits to be written goes out in the outcome's batch", true);
    const [b] = v.calls(call.batch([start2, done2, rateEvent(r)], 4, 4));
    v.answer(b, batchResult([inlineStarted(s2), event('step_completed', done2.data, NOW, s2), acquired(r)]));
    goesOn(v, r);
  }
  {
    const { v, s2, r, start2, done2 } = upToCall('orchestrator-rate-behind-outcome-undecided', "a rate limit call the World left undecided in an outcome's batch is written again", true);
    const [b] = v.calls(call.batch([start2, done2, rateEvent(r)], 4, 4));
    v.answer(b, ok({ eventBatch: { results: [ok({ event: inlineStarted(s2) }), ok({ event: event('step_completed', done2.data, NOW, s2) }), err('rate-decision-failed', 'try again')], allocated: 2 } }));
    v.log({ level: 'debug', message: 'Rate limit write refused before it was decided, sending it again', attributes: { workflowRunId: RUN_ID, eventType: 'rate_created', correlationId: r, status: 409, error: 'rate-decision-failed', resends: 0 } });
    const [c] = v.calls(call.create(rateEvent(r), 6, 6));
    v.answer(c, eventResult(acquired(r)));
    goesOn(v, r);
  }
  // The World doesn't say how many slots the batch took: the refused call's
  // counts, as the World seals it.
  {
    const { v, s2, r, start2, done2 } = upToCall('orchestrator-rate-behind-outcome-invalid', "a rate limit call the World refuses in an outcome's batch fails the run, in the slot after the refused one", true);
    // At the slots the core placed them at ahead of the answer.
    const at = (slot, e) => ({ ...e, eventId: `evnt_${String(slot).padStart(26, '0')}` });
    const [b] = v.calls(call.batch([start2, done2, rateEvent(r)], 4, 4));
    v.answer(b, ok({ eventBatch: { results: [ok({ event: at(5, inlineStarted(s2)) }), ok({ event: at(6, event('step_completed', done2.data, NOW, s2)) }), { err: { code: 'invalid_argument', sentinel: 'WorkflowWorldError', message: 'key too long', status: 400 } }] } }));
    await failWith(v, fatalOf('experimental_rateLimit() failed World validation: key too long', worldError('key too long', 400)), 6, 7);
    v.write(RATE_SOURCE);
  }
  {
    const { v, s2, r, start2, done2 } = upToCall('orchestrator-rate-behind-outcome-refused', "a refused outcome refuses the rate limit call in its batch, and the delivery ends as a refused outcome write ends it", true);
    v.stopAhead({ disabled: false });
    const [b] = v.calls(call.batch([start2, done2, rateEvent(r)], 4, 4));
    v.answer(b, ok({ eventBatch: { results: [ok({ event: inlineStarted(s2) }), err('run_expired', 'run is cancelled'), err('batch-earlier-position-failed', 'an earlier event was refused')] } }));
    const [get] = v.calls(call.runsGet());
    v.answer(get, ok({ run: run({ status: 'cancelled', ...R11 }) }));
    v.log(runEndedLog('cancelled', 'A run-ahead step_completed was refused (410: run is cancelled)')).done({ type: 'ack' }).write(RATE_SOURCE);
  }
  {
    const { v, s2, r, start2, done2 } = upToCall('orchestrator-rate-behind-outcome-no-barrier', "a World that may commit a rate limit call behind an outcome it refuses gets the call once it answered the outcome", false);
    const [b] = v.calls(call.create(start2, 4, 4));
    v.answer(b, eventResult(inlineStarted(s2)));
    const [d] = v.calls(call.create(done2, 5, 5));
    v.answer(d, eventResult(event('step_completed', done2.data, NOW, s2)));
    const [c] = v.calls(call.create(rateEvent(r), 6, 6));
    v.answer(c, eventResult(acquired(r)));
    goesOn(v, r);
  }
}

// Rate limit calls made at once go out in one batch, whose slots count once.
{
  const [r1, r2] = idsOf('rate', 'rate');
  const v = new Vector('orchestrator-rates-at-once', 'rate limit calls made at once go out in one batch, and the next write follows the slots it took', deliveryStart({ capabilities: { rateEventsInBatch: true } }));
  read(v, R11, [runCreated(), runStarted()]);
  v.replay(activation());
  v.command(rateCall, { type: 'rateScheduled', rateId: r1 });
  v.command(rateCall, { type: 'rateScheduled', rateId: r2 });
  v.replayed({ type: 'suspended' });
  const [b] = v.calls(call.batch([r1, r2].map((r) => callEvent('rate_created', rateData, r, 10)), 2, 2));
  const acquired = (r) => event('rate_acquired', { key: 'api', limit: 5, periodMs: 60_000, expiresAt: NOW + HOUR }, NOW, r);
  v.answer(b, batchResult([acquired(r1), acquired(r2)]));
  v.replay(resumed({ type: 'rateAcquired', at: NOW, rateId: r1 }, { type: 'rateAcquired', at: NOW, rateId: r2 }));
  completeRun(v, 4, 4);
  v.write('@workflow/core 5.13.2 runtime/spec9/in-band-writer.js > InBandWriter (writeRate, sendGroup)');
}

// The replay budget or the inline window runs out while a write is on the
// wire. The SDK's QuickJS orchestrator checks both once the write reached
// its VM, and hands off before it decides more; its node orchestrator checks
// them only before a replay, so a workflow that waits just suspends.
{
  const QJS_LOOP = '@workflow/core 5.13.2 runtime/quickjs-entrypoint.js > executeQuickJSWorkflow (the inline loop, budget_exhausted_requeue, deadline_handoff)';
  const quickjs = { executionContext: { workflowVm: 'quickjs' } };
  const qjsStart = () => deliveryStart({ limits: {}, workflowVms: ['node', 'quickjs'] });
  const log = [runCreated(), runStarted()];
  const sandboxReplay = (v, events, withRun = false) => v.turn.actions.push({ type: 'sandboxReplay', engine: 'quickjs', ...(withRun ? { run: run(quickjs) } : {}), events });
  const suspended = (v, operations) => v.feed({ type: 'sandboxReplayed', result: { type: 'suspended', operations } });
  const firstSuspended = (v, operations) => { suspended(v, operations); vmReturned(v, 2, 'suspended', operations.length); };
  const handedOff = (v, fields = {}) => v.done({ type: 'redeliver', after: 0 }, { exitReason: 'quickjs-continue', handoff: true, ...fields });
  // The run-ahead counts the SDK's QuickJS engine records on its span.
  const counts = { boundaries: 1, clock_drained_boundaries: 0, contexts_max: 1, depth: 10, depth_cap_steps: 0, drained_boundaries: 0, failure_stops: 0, hazard_stops: 0, repairs: 0 };
  const attributes = Object.fromEntries(Object.entries(counts).map(([name, count]) => [`workflow.run_ahead.${name}`, count]));
  const [w] = idsOf('wait');
  const resumeAt = NOW + HOUR;
  // A sleep whose creation lands `late` milliseconds after it was sent.
  const sleeps = (v, late, vm) => {
    read(v, vm ? quickjs : {}, log);
    if (vm) {
      sandboxReplay(v, log, true);
      firstSuspended(v, [{ type: 'wait', correlationId: w, resumeAt, hasCreatedEvent: false }]);
    } else {
      v.replay(activation());
      v.command(sleep(resumeAt), waitScheduled(w));
      v.replayed({ type: 'suspended' });
    }
    queued(v, v.calls(timer(w, resumeAt)));
    const created = newEvent('wait_created', { resumeAt, creatorMessageId: MSG }, w);
    const [b] = v.calls(call.batch([created], 2, 2));
    v.now = NOW + late;
    v.answer(b, batchResult([event('wait_created', created.data, v.now, w)]));
  };
  {
    const v = new Vector('orchestrator-quickjs-budget-wait', 'a QuickJS run whose replay budget runs out while its wait is recorded is handed to the next delivery, with the timer already sent', qjsStart());
    sleeps(v, 1_800_000, true);
    vmSuspended(v, 0, [{ type: 'wait', correlationId: w, hasCreatedEvent: true }]);
    handedOff(v).write(QJS_LOOP);
  }
  {
    const v = new Vector('orchestrator-quickjs-deadline-wait', 'a QuickJS run whose inline window ends while its wait is recorded is handed to the next delivery', qjsStart());
    sleeps(v, 130_000, true);
    vmSuspended(v, 0, [{ type: 'wait', correlationId: w, hasCreatedEvent: true }]);
    v.info('Invocation deadline reached, handing the run to the next delivery', { workflowRunId: RUN_ID, inlineStepsExecuted: 0 });
    handedOff(v).write(QJS_LOOP);
  }
  {
    const v = new Vector('orchestrator-node-budget-wait', 'a node run whose replay budget runs out while its wait is recorded suspends: the budget is checked before a replay', deliveryStart({ limits: {} }));
    sleeps(v, 1_800_000, false);
    v.parkRead().done({ type: 'ack' }).write(`${SPEC9} > runSpec9Delivery (replayBudget.isExhausted); ${BUDGET_SOURCE}`);
  }
  // A step whose outcome the workflow takes while it is on the wire, past
  // the replay budget.
  const steps = (v, s1) => {
    read(v, quickjs, log);
    sandboxReplay(v, log, true);
    firstSuspended(v, [{ type: 'step', correlationId: s1, stepId: STEP, input: val(STEP_INPUT), hasCreatedEvent: false }]);
    declareInline(v, [[s1, true]], 2, 2);
    // The SDK's QuickJS engine hands the host its state records, and reports
    // no optimization for the start.
    const start = runStep(s1, 1, NOW);
    start[0].stateRecords = true;
    v.steps(start);
    stepOutcome(v, { type: 'completed', output: val('[1]') });
    const done = newEvent('step_completed', { ...completedData('[1]'), ...latency({ events: log, preclaimed: false }) }, s1);
    writtenAhead(done, NOW);
    const [c] = v.calls(call.create(done, 3, 3));
    // The VM takes the outcome at the slot its write will take.
    sandboxReplay(v, [createdEvents[s1], { ...event('step_completed', done.data, NOW, s1), eventId: `evnt_${'4'.padStart(26, '0')}`, occurredAt: NOW }]);
    return { c, done };
  };
  {
    const [s1, s2] = idsOf('step', 'step');
    const v = new Vector('orchestrator-quickjs-budget-outcome', "a QuickJS run whose replay budget runs out while a step's outcome is written starts no other step: the next delivery does", qjsStart());
    const { c, done } = steps(v, s1);
    v.now = NOW + 1_800_000;
    suspended(v, [{ type: 'step', correlationId: s2, stepId: STEP, input: val(STEP_INPUT), hasCreatedEvent: false }]);
    v.answer(c, eventResult(event('step_completed', done.data, NOW, s1)));
    vmSuspended(v, 1, [{ type: 'step', correlationId: s2, hasCreatedEvent: false, stepId: STEP }]);
    handedOff(v, { attributes }).write(QJS_LOOP);
  }
  {
    const [s1] = idsOf('step');
    const v = new Vector('orchestrator-quickjs-budget-completes', "a QuickJS run that ends on the outcome its replay budget ran out on ends in the same delivery", qjsStart());
    const { c, done } = steps(v, s1);
    v.now = NOW + 1_800_000;
    v.answer(c, eventResult(event('step_completed', done.data, NOW, s1)));
    v.feed({ type: 'sandboxReplayed', result: { type: 'completed', output: val('[1]'), operations: [] } });
    vmCompleted(v);
    const data = { output: b64('devl[1]') };
    const [e] = v.calls(call.create(newEvent('run_completed', data), 4, 4));
    v.answer(e, eventResult(event('run_completed', data, v.now)));
    v.done({ type: 'ack' }, { attributes }).write(QJS_LOOP);
  }
}

// A coalesced re-run may hold the timer of the run's earliest open wait, so it
// has nothing to do only while that wait is far enough out.
{
  const SOURCE = '@workflow/core (040acc41) runtime/spec9/consumed-position.ts > isNoopDelivery; runtime/spec9/wait-timer.ts > coalescedTimerHorizonMs';
  const [r] = idsOf('rate');
  const rerun = (acquireAt) => deliveryStart({
    memory: { consumed: { slot: 3, nextTimerAt: acquireAt }, invocation: { messageId: 'msg_2', startedAt: NOW - 5 } },
    meta: { messageId: 'msg_2', deliveryCount: 2, invocationStartedAt: NOW - 5 },
  });
  const tail = (v, last) => {
    const [list] = v.calls({ method: 'events.list', input: { runId: RUN_ID, pagination: { limit: 1, sortOrder: 'desc' }, resolveData: 'none' } });
    v.answer(list, ok({ events: eventsPage({ data: [last], hasMore: true, cursor: 'c1' }) }));
  };
  const log = (acquireAt) => slotted([runCreated(), runStarted(), event('rate_created', { ...rateData, acquireAt }, T0 + 60, r)]);
  {
    const acquireAt = NOW + 10_000;
    const v = new Vector('orchestrator-noop-coalesced-timer', "a coalesced re-run that may hold the timer of the run's open wait replays and arms the wait again under a fresh key", rerun(acquireAt));
    tail(v, log(acquireAt).at(-1));
    read(v, R11, log(acquireAt), 3);
    v.replay(activation());
    v.command(rateCall, { type: 'rateScheduled', rateId: r });
    v.replayed({ type: 'suspended' });
    v.parkRead();
    queued(v, v.calls(timer(r, acquireAt, { notBefore: acquireAt - 5_000, key: `wait:${r}:${acquireAt}:s${Math.floor(NOW / 1000)}` })));
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const acquireAt = NOW + 10_001;
    const v = new Vector('orchestrator-noop-coalesced-timer-far', "a coalesced re-run has nothing to do when the run's open wait is too far out for its timer to have come", rerun(acquireAt));
    tail(v, log(acquireAt).at(-1));
    Object.assign(v.attributes, { 'workflow.noop_delivery': true, 'workflow.noop_delivery.reason': 'tail' });
    v.log({ level: 'debug', message: 'Nothing new since the last consumed position; acknowledging without a replay', attributes: { workflowRunId: RUN_ID, tailSlot: 3 } });
    v.done({ type: 'ack' }).write(SOURCE);
  }
}

// A rate limit call the World reserved again waits for a slot of its own.
{
  const [r] = idsOf('rate');
  const acquireAt = NOW + 2_000;
  const at = acquireAt + 15;
  const again = NOW + 60_000;
  const v = new Vector('orchestrator-rate-reserved-again', 'a rate limit call the World reserves again gets a timer for its new slot', deliveryStart());
  read(v, R11, slotted([runCreated(), runStarted()]));
  v.replay(activation());
  v.command(rateCall, { type: 'rateScheduled', rateId: r });
  v.replayed({ type: 'suspended' });
  const [c] = v.calls(call.create(callEvent('rate_created', rateData, r, 10), 2, 2));
  v.answer(c, eventResult({ ...event('rate_created', { ...rateData, acquireAt }, NOW, r), eventId: slotOf(3) }));
  v.parkRead();
  queued(v, v.calls(timer(r, acquireAt)));
  v.slotWait(acquireAt + 15 - NOW).wait(at);
  v.woke(at);
  const [claim] = v.calls(call.create(callEvent('rate_acquired', { createdSlot: 3 }, r, 10, at), 3, 3));
  v.answer(claim, eventResult({ ...event('rate_created', { ...rateData, acquireAt: again }, at, r), eventId: slotOf(4) }));
  v.pass();
  v.parkRead();
  queued(v, v.calls(timer(r, again, { notBefore: again - 5_000, now: at })));
  v.done({ type: 'ack' }).write('@workflow/core (040acc41) runtime/spec9/delivery.ts > noteCommitted');
}

// Unstamped messages, in a World that serializes a run's by their stamp.
{
  const SOURCE = '@workflow/core (9c2af435) runtime.ts; runtime/run-spec-routing.ts > isUnkeyedWake';
  const wake = (fields = {}) => deliveryStart({ capabilities: { maxConcurrency: true }, message: { wakeEventId: slotOf(3) }, ...fields });
  const forward = (v) => {
    const [get] = v.calls(call.runsGet());
    v.answer(get, ok({ run: run({ deploymentId: 'dpl_a' }) }));
    return v.calls(queueCall({ runId: RUN_ID, runSpecVersion: 9, wakeEventId: slotOf(3) }, { deploymentId: 'dpl_a', specVersion: 9 }))[0];
  };
  {
    const v = new Vector('orchestrator-unstamped-wake', "an unstamped wake is queued again with its run's spec version before anything replays", wake());
    v.answer(forward(v), ok({ queued: {} }));
    v.info('Forwarded an unstamped wake from an older SDK to the serialized queue', { workflowRunId: RUN_ID, specVersion: 9 });
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('orchestrator-unstamped-wake-dropped', 'an unstamped wake that cannot be queued again within the delivery limit leaves its run as it is', wake({ meta: { attempt: 49, deliveryCount: 49 } }));
    v.answer(forward(v), { err: { code: 'invalid_argument', message: 'no such topic' } });
    v.log({ level: 'error', message: 'Could not route an unstamped wake within the delivery limit. The run is unchanged. Check the queue and re-enqueue the run if it is waiting for this wake.', attributes: { workflowRunId: RUN_ID, attempt: 49, phase: 'forward' } });
    v.done({ type: 'ack' }).write(SOURCE);
  }
  {
    const v = new Vector('orchestrator-unstamped-superseded', 'an unstamped message carrying work that the fence refuses is retried as itself', wake({ message: { completeWaits: ['wait_01JQ8Z5K3M00000000000000AA'] } }));
    read(v, {}, slotted([runCreated(), runStarted()]));
    v.replay(activation());
    v.command(schedule(), scheduled(ids[0]));
    v.replayed({ type: 'suspended' });
    const [b] = v.calls(call.batch([newEvent('step_created', { ...stepCreatedData(), creatorMessageId: MSG }, ids[0])], 2, 2));
    v.answer(b, err('in_band_superseded', 'in-band count 2 is behind 3'));
    v.done({ type: 'retry', message: 'events.create failed (in_band_superseded): in-band count 2 is behind 3', error: { code: 'conflict', sentinel: 'in_band_superseded', message: 'in-band count 2 is behind 3' } }, { exitReason: 'superseded:in-band count 2 is behind 3' }).write('@workflow/core (9c2af435) runtime/spec9/delivery.ts > deliversUnstampedBesideHolder');
  }
}

// A run of a spec version its host does not run.
{
  const v = new Vector('orchestrator-spec-unsupported', "a run of a spec version earlier than its host runs fails", deliveryStart({ minSpecVersion: 9, message: { runSpecVersion: 9 } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run({ specVersion: 8, deploymentId: 'dpl_a' }) }));
  const [k] = v.calls(call.key());
  v.answer(k, ok({ encryptionKey: null }));
  const data = { error: await runError(new errs.FatalError('The run has spec version 8, but this SDK runs versions 9 to 11')), errorCode: 'RUNTIME_ERROR' };
  const [c] = v.calls({ method: 'events.create', input: { runId: RUN_ID, event: { eventType: 'run_failed', data, specVersion: 8 } } });
  v.answer(c, eventResult({ ...event('run_failed', data, NOW), specVersion: 8 }));
  v.done({ type: 'ack' }).write('the core: a host without an orchestrator of earlier spec versions');
}
