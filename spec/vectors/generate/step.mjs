// Generates spec/vectors/delivery/step-*.json: scripted step deliveries.
// Error payloads the core writes come from the SDK's own serializer.
import { onHost } from './host.mjs';
import { writeFileSync, mkdirSync, readdirSync, unlinkSync } from 'node:fs';
import { SDK, VECTORS } from './paths.mjs';
const OUT = `${VECTORS}/delivery`;
const ser = await import(`${SDK}/@workflow/core/dist/serialization.js`);
const errs = await import(`${SDK}/@workflow/errors/dist/index.js`);
const stepDelivery = await import(`${SDK}/@workflow/core/dist/runtime/spec9/step-delivery.js`);
const devalue = await import(`${SDK}/devalue/src/parse.js`);
const { START_REFUSED_WARNING } = await import(`${SDK}/@workflow/core/dist/runtime/spec9/step-executor.js`);

mkdirSync(OUT, { recursive: true });
for (const f of readdirSync(OUT)) if (f.startsWith('step-')) unlinkSync(`${OUT}/${f}`);

const b64 = (s) => Buffer.from(typeof s === 'string' ? Buffer.from(s, 'utf8') : s).toString('base64');
// A devalue value as the core and the SDK exchange it: `devl` and the text.
const val = (s) => b64('devl' + s);
const text = (bytes) => Buffer.from(bytes).toString('utf8');
// V8's stack without frames, as the core writes it, through the cause chain.
const noStack = (e) => { if (typeof e?.stack === 'string') Object.defineProperty(e, 'stack', { value: e.stack.split('\n').filter((l) => !l.startsWith('    at ')).join('\n'), writable: true, configurable: true, enumerable: false }); if (e?.cause instanceof Error) noStack(e.cause); return e; };
// The step error an SDK sends, and the payload the SDK writes for an error.
const stepError = async (e) => text((await ser.dehydrateStepError(noStack(e), RUN_ID, undefined, [], globalThis, true)).subarray(4));
const errorPayload = async (e) => b64(await ser.dehydrateStepError(noStack(e), RUN_ID, undefined, [], globalThis, true));

const RUN_ID = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX';
const STEP_ID = 'step_01JQ8Z5K3MFYCPCM3H3DPQJ2AE';
const WORKFLOW = 'order';
const STEP = 'charge';
const T0 = 1742984105076;
const CREATED = T0 + 100;
const NOW = T0 + 10_000;
const INPUT = '[[1],100]';

const run = (fields = {}) => ({ runId: RUN_ID, workflowName: WORKFLOW, status: 'running', specVersion: 9, createdAt: T0, updatedAt: T0, ...fields });
let eventSeq = 0;
const event = (eventType, data, createdAt, correlationId = STEP_ID) => ({
  runId: RUN_ID, eventId: `evnt_01JQ8Z5K3M00000000000000${String(++eventSeq).padStart(2, '0')}`,
  eventType, ...(data === undefined ? {} : { data }), correlationId, createdAt, specVersion: 9,
});
const created = () => event('step_created', { stepName: STEP, workflowName: WORKFLOW, input: b64('devl' + INPUT) }, CREATED);
const started = (attempt, at) => event('step_started', { stepName: STEP, attempt }, at);
const retrying = (attempt, at, retryAfter, error) => event('step_retrying', { stepName: STEP, attempt, error, retryAfter }, at);

// The workflow's queue, under no queue namespace.
const QUEUE = `__wkf_workflow_${WORKFLOW}`;
const deliveryStart = (fields = {}) => ({
  protocolVersion: 0,
  message: { runId: RUN_ID, stepId: STEP_ID, stepName: STEP, ...fields.message },
  meta: { queueName: QUEUE, messageId: 'msg_1', attempt: 1, deliveryCount: 1, createdAt: CREATED, ...fields.meta },
  now: NOW,
  entropy: b64(Buffer.alloc(32, 7)),
  registry: { workflows: [WORKFLOW], steps: [{ name: STEP, maxRetries: 2 }] },
  ...Object.fromEntries(Object.entries(fields).filter(([k]) => !['message', 'meta'].includes(k))),
});
// A run message queued with `queue.queue`.
const queueCall = (message, opts = {}) => ({ method: 'queue.queue', input: { queueName: QUEUE, message, ...(Object.keys(opts).length ? { opts } : {}) } });

// A delivery's script: the turn the session starts with, then each feed and
// the turn it returns, with the commands step code sends between them.
class Vector {
  constructor(file, name, start) {
    this.file = file; this.name = name; this.start = start; this.id = 0; this.now = start.now;
    this.turn = { actions: [] };
    this.script = [{ turn: this.turn }];
    this.logs = [];
  }
  // World calls in the current turn.
  calls(...calls) {
    return calls.map((call) => {
      const id = ++this.id;
      this.turn.actions.push({ type: 'worldCall', id, call });
      return id;
    });
  }
  // Feeds an answer. World results in a row go in one feed, as a host that
  // makes the calls together feeds them.
  feed(answer) {
    const last = this.script.at(-1);
    const results = (feed) => feed.answers.every((a) => a.type === 'worldResult');
    if (answer.type === 'worldResult' && last.feed?.now === this.now && results(last.feed) && last.turn.actions.length === 0) last.feed.answers.push(answer);
    else {
      this.turn = { actions: [] };
      this.script.push({ feed: { now: this.now, answers: [answer] }, turn: this.turn });
    }
    return this;
  }
  answer(id, result) { return this.feed({ type: 'worldResult', id, result }); }
  // The step the host starts.
  startStep(invocation) { this.turn.actions.push({ type: 'startStep', ...invocation }); return this; }
  stepDone(outcome, codeStartedAt) { return this.feed({ type: 'stepDone', stepId: STEP_ID, outcome, ...(codeStartedAt === undefined ? {} : { codeStartedAt }) }); }
  // The span attributes of the step whose outcome the feed brought.
  stepAttributes(attributes) { this.turn.actions.push({ type: 'stepAttributes', stepId: STEP_ID, attributes }); return this; }
  stepCommand(command, reply) { this.script.push({ stepCommand: { stepId: STEP_ID, command }, reply }); return this; }
  // A record the delivery logs after the one of its decision, as the SDK's
  // runtime logger logs it, or its step logger with the `step` namespace.
  log(level, message, attributes, namespace) { this.logs.push({ level, ...(namespace ? { namespace } : {}), message, attributes: { workflowRunId: RUN_ID, ...attributes } }); return this; }
  stepLog(level, message, attributes) { return this.log(level, message, { stepId: STEP_ID, ...attributes }, 'step'); }
  // How the SDK leaves out a delivery on another deployment than its run's
  // (`guardDeploymentAffinity`): its context, and what else it says.
  affinity(level, message, retryCount, attributes) { return this.log(level, message, { pinnedDeploymentId: 'dpl_a', actualDeploymentId: 'dpl_b', retryCount, maxRetries: 3, ...attributes }); }
  // `fail` is why the step fails without running, which the log decides.
  done(outcome, fail) { this.turn.actions.push({ type: 'done', outcome, ...this.report(outcome, fail) }); return this; }
  // What the delivery's span gains and what it logs
  // (`runtime/spec9/step-handler.js`): where the run's identity came from,
  // once the run is known to go on, and what the delivery decided to do with
  // its step, unless it ended before.
  report(outcome, fail) {
    const { logs = [], ...report } = this.decisionReport(outcome, fail);
    const all = [...logs, ...this.logs];
    return { ...report, ...(all.length > 0 ? { logs: all } : {}) };
  }
  decisionReport(outcome, fail) {
    const { message, meta } = this.start;
    const actions = this.script.flatMap((step) => step.turn?.actions ?? []);
    const answers = this.script.flatMap((step) => step.feed?.answers ?? []);
    const answered = (key) => answers.flatMap((a) => (a.result?.ok?.[key] ? [a.result.ok[key]] : []));
    if (answered('run').some((r) => r.status === 'completed')) return {};
    const attributes = { 'workflow.step.dispatch_prologue': message.runContext ? 'run_context' : 'runs_get' };
    const methods = actions.flatMap((a) => (a.type === 'worldCall' ? [a.call] : []));
    const rerouted = methods.some((c) => c.method === 'queue.queue' && c.input.message.deploymentMismatchRetryCount !== undefined);
    const mismatched = methods.some((c) => c.input.event?.data?.errorCode === 'DEPLOYMENT_MISMATCH');
    if (rerouted || mismatched) return { attributes };
    const own = { 'step.id': STEP_ID, 'step.name': STEP };
    if (fail === 'max-deliveries') return { attributes: { ...attributes, ...own, 'step.delivery.decision': 'fail', 'step.delivery.reason': fail }, logs: [{ level: 'warn', message: 'Step message delivered past max deliveries', attributes: { workflowRunId: RUN_ID, stepId: STEP_ID, stepName: STEP, attempt: meta.attempt, maxDeliveries: 48 } }] };
    const pages = answered('events');
    const needsLog = stepDelivery.stepDeliveryNeedsLogRead({ deliveryCount: meta.deliveryCount, stepAttempt: message.stepAttempt, stepResent: message.stepResent });
    const events = pages.flatMap((page) => page.data).map(({ data, createdAt, ...e }) => ({ ...e, createdAt: new Date(createdAt), eventData: { ...data, ...(data?.retryAfter ? { retryAfter: new Date(data.retryAfter) } : {}), ...(data?.leaseExpiresAt ? { leaseExpiresAt: new Date(data.leaseExpiresAt) } : {}) } }));
    const decision = needsLog
      ? stepDelivery.decideStepDelivery({ events, stepId: STEP_ID, maxRetries: 2, nowMs: this.now })
      : stepDelivery.firstDeliveryDecision(message.stepAttempt);
    const reason = 'reason' in decision ? decision.reason : undefined;
    if (fail !== reason && fail) throw new Error(`${this.file}: ${fail}, not ${reason}`);
    Object.assign(attributes, own, {
      'step.delivery.decision': decision.action,
      'step.delivery.log_read': needsLog ? 'full_log' : 'none',
      ...(reason ? { 'step.delivery.reason': reason } : {}),
      ...(decision.action === 'redeliver' ? { 'step.delivery.timeout_seconds': decision.timeoutSeconds } : {}),
    });
    const record = { workflowRunId: RUN_ID, stepId: STEP_ID, deliveryCount: meta.deliveryCount, decision: decision.action, ...(reason ? { reason } : {}) };
    return { attributes, logs: [{ level: 'debug', message: 'Step delivery decision', attributes: record }] };
  }
  write(source) {
    writeFileSync(`${OUT}/${this.file}.json`, JSON.stringify({ name: this.name, source, kind: 'delivery', ...onHost(this.start), script: this.script }, null, 2) + '\n');
  }
}

const SDK_SOURCE = '@workflow/core 5.13.2 runtime/spec9/step-handler.js > handleStepMessage';

// An `events.list` page: more follows while it has a cursor, and the log's
// counts are its in-band count.
const eventsPage = ({ data, cursor, seqInBand, maxEvents }) => ({
  data,
  ...(cursor ? { cursor } : {}),
  hasMore: Boolean(cursor),
  ...(seqInBand !== undefined ? { snapshot: { seq: seqInBand, seqInBand } } : {}),
  ...(maxEvents !== undefined ? { maxEvents } : {}),
});

const call = {
  // The run's metadata, without its payloads, as the SDK's step handler
  // reads it (`runs.get(runId, { resolveData: 'none' })`).
  runsGet: () => ({ method: 'runs.get', input: { runId: RUN_ID, resolveData: 'none' } }),
  list: (cursor) => ({ method: 'events.list', input: { runId: RUN_ID, ...(cursor ? { pagination: { cursor } } : {}) } }),
  key: () => ({ method: 'runs.getEncryptionKey', input: { runId: RUN_ID, deploymentId: '' } }),
  get: (eventId) => ({ method: 'events.get', input: { runId: RUN_ID, eventId } }),
  create: (eventType, data, options = {}) => ({ method: 'events.create', input: { runId: RUN_ID, event: { eventType, data, correlationId: STEP_ID, specVersion: 9 }, options } }),
  wake: () => queueCall({ runId: RUN_ID, runSpecVersion: 9 }, { specVersion: 9 }),
};
const ok = (value) => ({ ok: value });
const eventResult = (e) => ok({ event: { event: e } });

// Reads the run, then its log in one page.
const readRunAndLog = (v, events) => {
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  const [list, key] = v.calls(call.list(), call.key());
  v.answer(list, ok({ events: eventsPage({ data: events }) })).answer(key, ok({ encryptionKey: null }));
};
// Reads the step's creation for its input, with the run's key when the
// delivery has not read it.
const readInput = (v, creation, key = true) => {
  if (key) {
    const [get, k] = v.calls(call.get(creation.eventId), call.key());
    v.answer(get, eventResult(creation)).answer(k, ok({ encryptionKey: null }));
  } else {
    const [get] = v.calls(call.get(creation.eventId));
    v.answer(get, eventResult(creation));
  }
};
// Starts an attempt and has the SDK run it; `key` reads the run's key after
// the start, on a delivery that has not read it.
const startAttempt = (v, attempt, options, startedAt, firstStartedAt = startedAt, { key = false, runStartedAt = v.now, rootRunId = RUN_ID } = {}) => {
  const [start] = v.calls(call.create('step_started', { stepName: STEP, attempt }, options));
  v.answer(start, eventResult(started(attempt, startedAt)));
  if (key) {
    const [k] = v.calls(call.key());
    v.answer(k, ok({ encryptionKey: null }));
  }
  v.startStep({
    run: { runId: RUN_ID, workflowName: WORKFLOW, startedAt: runStartedAt, rootRunId, url: '', encryption: false, streamPrefix: `${RUN_ID.replace('wrun_', 'strm_')}_user`, specVersion: 9 },
    stepId: STEP_ID, stepName: STEP, input: val(INPUT), attempt, maxAttempts: 3, startedAt: firstStartedAt, inline: false,
  });
};
// Reads the run, then the step's creation the message names.
const readRunAndInput = (v, creation) => {
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  readInput(v, creation);
};
// A message as the SDK sends it for a step created by `creation`.
const RUN_STARTED = T0 + 50;
const stepMessage = (creation, fields = {}) => ({
  stepCreatedEventId: creation.eventId, stepCreatedAt: CREATED, stepInput: { input: creation.data.input },
  runContext: { deploymentId: '', specVersion: 9, startedAt: RUN_STARTED, rootRunId: RUN_ID }, ...fields,
});
const redelivery = (attempt = 2) => ({ meta: { attempt, deliveryCount: attempt } });
const wake = (v) => { const [w] = v.calls(call.wake()); v.answer(w, ok({ queued: {} })); };

// 1. The first attempt completes.
{
  const creation = created();
  const v = new Vector('step-completes', "a step completes on its first attempt, from the run's identity and the input its message carries", deliveryStart({ message: stepMessage(creation) }));
  startAttempt(v, 1, { stepCreatedAt: CREATED }, NOW + 5, NOW + 5, { key: true, runStartedAt: RUN_STARTED });
  v.stepDone({ type: 'completed', output: val('[42]') });
  const [w] = v.calls(call.create('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }));
  v.answer(w, eventResult(event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, NOW + 6)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE} (resolveRunIdentity, readDeliveryDecision, resolveStepInput); runtime/spec9/step-delivery.js > stepDeliveryNeedsLogRead`);
}

// 2. An attempt fails and is retried a second later.
const boom = await stepError(new Error('boom'));
{
  const creation = created();
  const v = new Vector('step-retries', 'a failed attempt is retried one second later', deliveryStart({ message: { stepCreatedEventId: creation.eventId, stepCreatedAt: CREATED } }));
  readRunAndInput(v, creation);
  startAttempt(v, 1, { stepCreatedAt: CREATED }, NOW + 5);
  v.now = NOW + 20;
  v.stepDone({ type: 'failed', error: val(boom), message: 'boom', fatal: false });
  const data = { stepName: STEP, attempt: 1, error: b64('devl' + boom), retryAfter: NOW + 1020 };
  const [w] = v.calls(call.create('step_retrying', data));
  v.answer(w, eventResult(event('step_retrying', data, NOW + 21)));
  wake(v);
  v.done({ type: 'redeliver', after: 1000 }).write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > executeStep`);
}

// 3. An error that names its retry time.
{
  const creation = created();
  const v = new Vector('step-retries-at-error-time', "a retry is due at the time the step's error names", deliveryStart({ message: { stepCreatedEventId: creation.eventId, stepCreatedAt: CREATED } }));
  readRunAndInput(v, creation);
  startAttempt(v, 1, { stepCreatedAt: CREATED }, NOW + 5);
  const retryAfter = NOW + 5_500;
  const err = await stepError(new errs.RetryableError('later', { retryAfter: new Date(retryAfter) }));
  // The host sends the delay; the core adds it to the feed's time.
  v.stepDone({ type: 'failed', error: val(err), message: 'later', fatal: false, retryAfterMs: retryAfter - v.now });
  const data = { stepName: STEP, attempt: 1, error: b64('devl' + err), retryAfter };
  const [w] = v.calls(call.create('step_retrying', data));
  v.answer(w, eventResult(event('step_retrying', data, NOW + 21)));
  wake(v);
  v.done({ type: 'redeliver', after: 6000 }).write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > executeStep`);
}

// 4. A fatal error fails the step at once.
{
  const creation = created();
  const v = new Vector('step-fatal-error', 'a fatal error fails the step without a retry', deliveryStart({ message: { stepCreatedEventId: creation.eventId, stepCreatedAt: CREATED } }));
  readRunAndInput(v, creation);
  startAttempt(v, 1, { stepCreatedAt: CREATED }, NOW + 5);
  const err = await stepError(new errs.FatalError('declined'));
  v.stepDone({ type: 'failed', error: val(err), message: 'declined', fatal: true });
  const data = { stepName: STEP, workflowName: WORKFLOW, attempt: 1, error: b64('devl' + err) };
  const [w] = v.calls(call.create('step_failed', data, { afterStepBody: true }));
  v.answer(w, eventResult(event('step_failed', data, NOW + 21)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > executeStep`);
}

// 4b. A step its abort signal ended fails at once: the core records the
// abort as the SDK's promoteAbortErrorToFatal makes it, a FatalError with
// the abort's message and stack.
{
  const { promoteAbortErrorToFatal } = await import(`${SDK}/@workflow/core/dist/types.js`);
  const creation = created();
  const v = new Vector('step-aborted', "a step its abort signal ended fails without a retry, its abort recorded as a FatalError", deliveryStart({ message: { stepCreatedEventId: creation.eventId, stepCreatedAt: CREATED } }));
  readRunAndInput(v, creation);
  startAttempt(v, 1, { stepCreatedAt: CREATED }, NOW + 5);
  const abort = noStack(Object.assign(new Error('the order was cancelled'), { name: 'AbortError' }));
  abort.stack = 'AbortError: the order was cancelled';
  const sent = await stepError(abort);
  v.stepDone({ type: 'failed', error: val(sent), message: 'the order was cancelled', fatal: false, aborted: true });
  const recorded = await stepError(promoteAbortErrorToFatal(abort));
  const data = { stepName: STEP, workflowName: WORKFLOW, attempt: 1, error: b64('devl' + recorded) };
  const [w] = v.calls(call.create('step_failed', data, { afterStepBody: true }));
  v.answer(w, eventResult(event('step_failed', data, NOW + 21)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > executeStep; types.js > promoteAbortErrorToFatal`);
}

// 5. The last attempt fails: the step fails with the error as its cause.
{
  const log = [
    created(), started(1, CREATED + 10), retrying(1, CREATED + 20, CREATED + 1020, b64('devl' + boom)),
    started(2, CREATED + 1030), retrying(2, CREATED + 1040, CREATED + 2040, b64('devl' + boom)),
  ];
  const v = new Vector('step-last-attempt-fails', "the last attempt's failure fails the step, with the step's error as its cause",
    deliveryStart({ message: { stepAttempt: 3 }, meta: { attempt: 3, deliveryCount: 3 } }));
  readRunAndLog(v, log);
  readInput(v, log[0], false);
  startAttempt(v, 3, {}, NOW + 5, CREATED + 10);
  v.stepDone({ type: 'failed', error: val(boom), message: 'boom', fatal: false });
  const msg = `Step "${STEP}" failed after 2 retries: boom`;
  const stack = 'Error: boom';
  // The core splices the step's error in as the SDK's encoding of the
  // wrapper flattens it, sharing the stack both carry.
  const wrapper = noStack(new errs.FatalError(msg));
  wrapper.cause = noStack(new Error('boom'));
  // The SDK gives the wrapper the stack of the step's error.
  wrapper.stack = wrapper.cause.stack;
  if (wrapper.stack !== stack) throw new Error(`stack ${wrapper.stack}`);
  const sdk = await stepError(wrapper);
  const data = { stepName: STEP, workflowName: WORKFLOW, attempt: 3, error: b64('devl' + sdk) };
  const [w] = v.calls(call.create('step_failed', data, { afterStepBody: true }));
  v.answer(w, eventResult(event('step_failed', data, NOW + 21)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > executeStep`);
}

// 6. Every attempt started and the last left no result: fail without running.
{
  const log = [
    created(), started(1, CREATED + 10), retrying(1, CREATED + 20, CREATED + 1020, b64('devl' + boom)),
    started(2, CREATED + 1030), retrying(2, CREATED + 1040, CREATED + 2040, b64('devl' + boom)),
    started(3, CREATED + 2050),
  ];
  const v = new Vector('step-attempts-used-up', 'a step whose attempts all started fails without running again',
    deliveryStart({ message: { stepAttempt: 3 }, meta: { attempt: 4, deliveryCount: 4 } }));
  readRunAndLog(v, log);
  const msg = `Step "${STEP}" exceeded max retries (2 retries): attempt 3 started at ${new Date(CREATED + 2050).toISOString()} and never recorded a result. The invocation running it likely crashed, ran out of memory, hit its timeout, or was stopped before it could record the result. Check that invocation's logs for the cause.`;
  const data = { stepName: STEP, workflowName: WORKFLOW, attempt: 4, error: await errorPayload(new errs.FatalError(msg)) };
  const [w] = v.calls(call.create('step_failed', data));
  v.answer(w, eventResult(event('step_failed', data, NOW + 1)));
  wake(v);
  v.stepLog('error', 'Step exceeded max retries', { stepName: STEP, attempt: 4, maxRetries: 2, lastStartedAt: new Date(CREATED + 2050).toISOString() });
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/spec9/step-delivery.js > decideStepDelivery; step-executor.js > failStepForExhaustedRetries`);
}

// 7. A redelivery before the retry is due.
{
  const log = [created(), started(1, CREATED + 10), retrying(1, CREATED + 20, NOW + 2_500, b64('devl' + boom))];
  const v = new Vector('step-retry-not-due', 'a delivery before the retry is due asks for the message again when it is',
    deliveryStart({ meta: { attempt: 2, deliveryCount: 2 } }));
  readRunAndLog(v, log);
  v.done({ type: 'redeliver', after: 3000 }).write(`${SDK_SOURCE}; runtime/spec9/step-delivery.js > decideStepDelivery`);
}

// 8. The step already finished: wake the orchestrator in case it was never woken.
{
  const log = [created(), started(1, CREATED + 10), event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, CREATED + 20)];
  const v = new Vector('step-already-finished', 'a finished step wakes the orchestrator and runs nothing',
    deliveryStart({ meta: { attempt: 2, deliveryCount: 2 } }));
  readRunAndLog(v, log);
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/spec9/step-delivery.js > decideStepDelivery`);
}

// 9. The run finished.
{
  const v = new Vector('step-run-finished', 'a delivery for a finished run runs nothing', deliveryStart());
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run({ status: 'completed', completedAt: T0 + 50 }) }));
  v.log('debug', 'Run already finished, skipping background step', { status: 'completed' });
  v.done({ type: 'ack' }).write(`${SDK_SOURCE} > resolveRunIdentity`);
}
{
  const log = [created(), event('run_failed', { error: b64('devl[1]') }, CREATED + 5, '')];
  const v = new Vector('step-run-failed-in-log', "a run the log shows finished runs nothing, even while the run's status lags", deliveryStart(redelivery()));
  readRunAndLog(v, log);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/spec9/step-delivery.js > decideStepDelivery`);
}

// 10. An unregistered step fails without starting.
{
  const creation = created();
  const v = new Vector('step-not-registered', 'a step the SDK has not registered fails without starting',
    deliveryStart({ registry: { workflows: [WORKFLOW], steps: [] }, message: stepMessage(creation) }));
  const [k] = v.calls(call.key());
  v.answer(k, ok({ encryptionKey: null }));
  const msg = `Step "${STEP}" is not registered in the current deployment. This usually indicates a build or bundling issue that caused the step to not be included in the deployment.`;
  const data = { stepName: STEP, workflowName: WORKFLOW, attempt: 1, error: await errorPayload(new errs.FatalError(msg)) };
  const [w] = v.calls(call.create('step_failed', data));
  v.answer(w, eventResult(event('step_failed', data, NOW + 1)));
  wake(v);
  v.log('error', 'Step function not registered, failing step', { stepId: STEP_ID, stepName: STEP });
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > executeStep`);
}

// 11. The World throttles the start.
{
  const creation = created();
  const v = new Vector('step-start-throttled', 'a throttled start asks for the message again after the time the World names', deliveryStart({ message: stepMessage(creation, { runContext: undefined }) }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  const [start] = v.calls(call.create('step_started', { stepName: STEP, attempt: 1 }, { stepCreatedAt: CREATED }));
  v.answer(start, { err: { code: 'resource_exhausted', message: 'slow down', sentinel: 'throttled', retryAfter: 2500 } });
  v.logs.push({ level: 'info', message: 'Throttled on step_started, deferring', attributes: { retryAfterSeconds: 3 } });
  v.done({ type: 'redeliver', after: 3000 }).write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > executeStep`);
}

// 12. Past the most deliveries, a step no delivery started for an hour fails.
{
  const now = CREATED + 2 * 60 * 60 * 1000;
  const v = new Vector('step-past-max-deliveries', 'a step message past the most deliveries fails a step no delivery started for an hour',
    deliveryStart({ now, meta: { attempt: 49, deliveryCount: 49 } }));
  readRunAndLog(v, [created()]);
  const msg = `Step "${STEP}" failed with MAX_DELIVERIES_EXCEEDED: its queue message was delivered 49 times (more than 48) without the step starting`;
  const data = { stepName: STEP, workflowName: WORKFLOW, attempt: 1, error: await errorPayload(new errs.FatalError(msg)) };
  const [w] = v.calls(call.create('step_failed', data));
  v.answer(w, eventResult(event('step_failed', data, now + 1)));
  wake(v);
  v.stepLog('error', 'Step message exceeded max deliveries without starting', { stepName: STEP, errorCode: 'MAX_DELIVERIES_EXCEEDED', deliveries: 49, maxDeliveries: 48 });
  v.done({ type: 'ack' }, 'max-deliveries').write(`${SDK_SOURCE} > readDeliveryDecision; runtime/spec9/step-delivery.js > stepDeliveryStalled`);
}

// 13. A log read in pages.
{
  const v = new Vector('step-log-in-pages', 'the log is read page by page before the delivery decides', deliveryStart(redelivery()));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  const other = event('step_created', { stepName: 'ship', workflowName: WORKFLOW, input: b64('devl[[1],1]') }, CREATED - 50, 'step_01JQ8Z5K3MFYCPCM3H3DPQJ2AD');
  const [list, key] = v.calls(call.list(), call.key());
  v.answer(list, ok({ events: eventsPage({ data: [other], cursor: 'page2' }) })).answer(key, ok({ encryptionKey: null }));
  const [list2] = v.calls(call.list('page2'));
  const creation = created();
  v.answer(list2, ok({ events: eventsPage({ data: [creation] }) }));
  readInput(v, creation, false);
  startAttempt(v, 1, { stepCreatedAt: CREATED }, NOW + 5);
  v.stepDone({ type: 'completed', output: val('[42]') });
  const [w] = v.calls(call.create('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }));
  v.answer(w, eventResult(event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, NOW + 6)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE} > readDeliveryDecision`);
}

// 14. The run ended while the step ran.
{
  const creation = created();
  const v = new Vector('step-run-expired', 'an outcome the World refuses because the run ended acknowledges the message', deliveryStart({ message: { stepCreatedEventId: creation.eventId, stepCreatedAt: CREATED } }));
  readRunAndInput(v, creation);
  startAttempt(v, 1, { stepCreatedAt: CREATED }, NOW + 5);
  v.stepDone({ type: 'completed', output: val('[42]') });
  const [w] = v.calls(call.create('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }));
  v.answer(w, { err: { code: 'conflict', message: 'run is completed', sentinel: 'run_expired' } });
  v.stepLog('warn', 'Workflow run gone, skipping step', { during: 'outcome', status: 410, message: 'run is completed' });
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > executeStep`);
}

// Deployment affinity.
const GUARD_SOURCE = '@workflow/core 5.13.2 runtime/deployment-guard.js > guardDeploymentAffinity; runtime/spec9/step-handler.js > handleStepMessage';
const pinned = (fields = {}) => deliveryStart({ deploymentId: 'dpl_b', capabilities: { deploymentAffinity: true }, ...fields });
const runError = async (e) => b64(await ser.dehydrateRunError(noStack(e), RUN_ID, undefined, globalThis, true));
const readPinnedRun = (v) => {
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run({ deploymentId: 'dpl_a' }) }));
};
const mismatchFailed = (error) => ({ method: 'events.create', input: { runId: RUN_ID, event: { eventType: 'run_failed', data: { error, errorCode: 'DEPLOYMENT_MISMATCH' }, specVersion: 9 }, options: {} } });

// 15. A step delivered to another deployment is re-routed to its run's.
{
  const v = new Vector('step-deployment-reroute', "a step delivered to a deployment other than its run's is queued again on the run's deployment", pinned({ message: { stepAttempt: 2, deploymentMismatchRetryCount: 1 } }));
  readPinnedRun(v);
  const [q] = v.calls(queueCall({ runId: RUN_ID, runSpecVersion: 9, deploymentMismatchRetryCount: 2, stepId: STEP_ID, stepName: STEP, stepAttempt: 2 }, { deploymentId: 'dpl_a', delaySeconds: 2, retentionSeconds: 7 * 86_400, specVersion: 9 }));
  v.answer(q, ok({ queued: {} }));
  v.affinity('warn', 'Workflow run received by a deployment it is not pinned to; re-routing to its own deployment', 1, { attempt: 2, delaySeconds: 2 });
  v.done({ type: 'ack' }).write(GUARD_SOURCE);
}

// 16. The re-routes are spent.
{
  const v = new Vector('step-deployment-mismatch', 'a step still delivered to the wrong deployment after its re-routes fails the run', pinned({ message: { deploymentMismatchRetryCount: 3 } }));
  readPinnedRun(v);
  const [c] = v.calls(mismatchFailed(await runError(new errs.WorkflowDeploymentMismatchError(RUN_ID, 'dpl_a', 'dpl_b', { recoveryAttempts: 3 }))));
  v.answer(c, { err: { code: 'conflict', message: 'run is failed', sentinel: 'entity_conflict' } });
  v.affinity('error', 'Workflow run kept arriving at a deployment it is not pinned to after re-routing; failing the run', 3);
  v.done({ type: 'ack' }).write(GUARD_SOURCE);
}

// 17. Worlds without deployment affinity run the step anywhere.
{
  const v = new Vector('step-deployment-unpinned', 'a World without deployment affinity runs a step on any deployment', deliveryStart({ deploymentId: 'dpl_b', ...redelivery() }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run({ deploymentId: 'dpl_a' }) }));
  const [list, key] = v.calls(call.list(), { method: 'runs.getEncryptionKey', input: { runId: RUN_ID, deploymentId: 'dpl_a' } });
  v.answer(list, ok({ events: eventsPage({ data: [created(), event('run_completed', { output: b64('devl[1]') }, CREATED + 1, '')] }) })).answer(key, ok({ encryptionKey: null }));
  v.done({ type: 'ack' }).write(`${GUARD_SOURCE} (capabilities.deploymentAffinity)`);
}

// 18. A message from an older producer names no creation: the delivery reads
// the log to find it, then reads it.
{
  const creation = created();
  const v = new Vector('step-input-from-log', "a first delivery whose message names no creation finds it in the log and reads it", deliveryStart());
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  const [list, key] = v.calls(call.list(), call.key());
  v.answer(list, ok({ events: eventsPage({ data: [creation] }) })).answer(key, ok({ encryptionKey: null }));
  readInput(v, creation, false);
  startAttempt(v, 1, { stepCreatedAt: CREATED }, NOW + 5);
  v.stepDone({ type: 'completed', output: val('[42]') });
  const [w] = v.calls(call.create('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }));
  v.answer(w, eventResult(event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, NOW + 6)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE} > resolveStepInput`);
}

// 19. The event a message names is not the step's creation.
{
  // A step_started that is not an inline step's creation, though it holds an input.
  const other = event('step_started', { stepName: STEP, attempt: 1, input: b64('devl' + INPUT) }, CREATED + 10);
  const v = new Vector('step-input-not-creation', "a message that names an event other than the step's creation fails the delivery", deliveryStart({ message: { stepCreatedEventId: other.eventId } }));
  const [get] = v.calls(call.runsGet());
  v.answer(get, ok({ run: run() }));
  const [e, k] = v.calls(call.get(other.eventId), call.key());
  v.answer(e, eventResult(other)).answer(k, ok({ encryptionKey: null }));
  v.done({ type: 'retry', message: `event ${other.eventId} of run ${RUN_ID} is not the creation of step ${STEP_ID}` }).write(`${SDK_SOURCE} > resolveStepInput`);
}

// 20. A message that carries the run's identity is re-routed without reading the run.
{
  const creation = created();
  const context = { deploymentId: 'dpl_a', specVersion: 9, startedAt: RUN_STARTED, rootRunId: RUN_ID };
  const hookResumeTiming = { resumeRequestedAtMs: NOW - 300, queuePublishRequestedAtMs: NOW - 280, strategy: 'sequential', consumerStartedAtMs: NOW - 200 };
  const message = stepMessage(creation, { runContext: context, hookResumeTiming });
  const v = new Vector('step-deployment-reroute-context', "a step whose message names its run's deployment is re-routed there without reading the run, its resume's timing kept", pinned({ message }));
  const [q] = v.calls(queueCall({ runId: RUN_ID, runSpecVersion: 9, deploymentMismatchRetryCount: 1, stepId: STEP_ID, stepName: STEP, stepCreatedEventId: creation.eventId, stepCreatedAt: CREATED, stepInput: message.stepInput, runContext: context, hookResumeTiming }, { deploymentId: 'dpl_a', delaySeconds: 1, retentionSeconds: 7 * 86_400, specVersion: 9 }));
  v.answer(q, ok({ queued: {} }));
  v.affinity('warn', 'Workflow run received by a deployment it is not pinned to; re-routing to its own deployment', 0, { attempt: 1, delaySeconds: 1 });
  v.done({ type: 'ack' }).write(`${GUARD_SOURCE} (runContext); runtime/spec9/delivery.js > guardDeployment`);
}

// 21. A retry's message reads the log, though it carries the run's identity and input.
{
  const log = [created(), started(1, CREATED + 10), retrying(1, CREATED + 20, CREATED + 1020, b64('devl' + boom))];
  const context = { deploymentId: '', specVersion: 9, startedAt: RUN_STARTED, rootRunId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0ROOT' };
  const v = new Vector('step-retry-reads-log', "a retry's delivery reads the log before it runs, with the run's identity and input from its message",
    deliveryStart({ message: stepMessage(log[0], { runContext: context }), ...redelivery() }));
  const [list, key] = v.calls(call.list(), call.key());
  v.answer(list, ok({ events: eventsPage({ data: log }) })).answer(key, ok({ encryptionKey: null }));
  startAttempt(v, 2, {}, NOW + 5, CREATED + 10, { runStartedAt: RUN_STARTED, rootRunId: context.rootRunId });
  v.stepDone({ type: 'completed', output: val('[42]') });
  const [w] = v.calls(call.create('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }));
  v.answer(w, eventResult(event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, NOW + 6)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE} > readDeliveryDecision; runtime/spec9/step-delivery.js > stepDeliveryNeedsLogRead`);
}

// 22. The first delivery of an inline step's retry reads the log, and its
// input from the inline step's first start.
{
  const first = event('step_started', { stepName: STEP, attempt: 1, workflowName: WORKFLOW, input: b64('devl' + INPUT), inline: true }, CREATED);
  const log = [first, retrying(1, CREATED + 20, CREATED + 1020, b64('devl' + boom))];
  const v = new Vector('step-inline-retry', "the first delivery of an inline step's retry reads the log, and the input from the step's inline start",
    deliveryStart({ message: { stepAttempt: 2, stepCreatedEventId: first.eventId, runContext: { deploymentId: '', specVersion: 9, startedAt: RUN_STARTED, rootRunId: RUN_ID } } }));
  const [list, key] = v.calls(call.list(), call.key());
  v.answer(list, ok({ events: eventsPage({ data: log }) })).answer(key, ok({ encryptionKey: null }));
  readInput(v, first, false);
  startAttempt(v, 2, {}, NOW + 5, CREATED, { runStartedAt: RUN_STARTED });
  v.stepDone({ type: 'completed', output: val('[42]') });
  const [w] = v.calls(call.create('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }));
  v.answer(w, eventResult(event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, NOW + 6)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE} > readDeliveryDecision, resolveStepInput; runtime/spec9/step-delivery.js > stepDeliveryNeedsLogRead`);
}

// 23. A resent message's first delivery reads the log, which may show the step finished.
{
  const creation = created();
  const log = [creation, started(1, CREATED + 10), event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, CREATED + 20)];
  const v = new Vector('step-resent-reads-log', "a resent message's first delivery reads the log and finds the step finished",
    deliveryStart({ message: stepMessage(creation, { stepResent: true }) }));
  const [list, key] = v.calls(call.list(), call.key());
  v.answer(list, ok({ events: eventsPage({ data: log }) })).answer(key, ok({ encryptionKey: null }));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE} > readDeliveryDecision; runtime/spec9/step-delivery.js > stepDeliveryNeedsLogRead`);
}

// Step code sets the run's attributes while its attempt runs: the core
// checks the change and hands back the out-of-band write.
{
  const { validateAttributeChanges } = await import(`${SDK}/@workflow/world/dist/attributes-validation.js`);
  const reserved = [{ key: '$tenant', value: 'acme' }];
  let message;
  try { validateAttributeChanges(reserved); } catch (error) { message = error.message; }
  const creation = created();
  const v = new Vector('step-sets-attributes', 'step code sets attributes with an out-of-band write naming its attempt', deliveryStart({ message: stepMessage(creation) }));
  startAttempt(v, 1, { stepCreatedAt: CREATED }, NOW + 5, NOW + 5, { key: true, runStartedAt: RUN_STARTED });
  const changes = [{ key: 'region', value: 'eu' }, { key: 'plan', value: null }];
  v.stepCommand({ type: 'setAttributes', changes }, {
    type: 'call',
    call: { method: 'events.create', input: { runId: RUN_ID, event: { eventType: 'attr_set', data: { changes, writer: { type: 'step', stepId: STEP_ID, attempt: 1 } }, specVersion: 9 }, options: {} } },
  });
  v.stepCommand({ type: 'setAttributes', changes: reserved }, { type: 'rejected', message, name: 'FatalError', code: 'attribute_key_reserved', fields: { key: '$tenant', prefix: '$' } });
  v.stepDone({ type: 'completed', output: val('[42]') });
  const [w] = v.calls(call.create('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }));
  v.answer(w, eventResult(event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, NOW + 6)));
  wake(v);
  v.done({ type: 'ack' }).write('set-attributes.js > setAttributes (step context); attribute-changes.js; @workflow/world attributes-validation.js > validateAttributeChanges');
}

// A retry under a lock slot whose lease passed fails without running.
{
  const lease = NOW - 1000;
  const lockId = 'lock_01JQ8Z5K3M6G4WXDR51YHYTE1C';
  const log = [
    event('lock_acquired', { key: 'db', fencingToken: 7, leaseExpiresAt: lease }, T0 + 60, lockId),
    created(), started(1, CREATED + 10), retrying(1, CREATED + 20, CREATED + 1020, b64('devl' + boom)),
  ];
  const v = new Vector('step-lock-lost', 'a retry of a step created under a lock slot whose lease has passed fails with LockLostError without running',
    deliveryStart({ message: { stepAttempt: 2 }, ...redelivery(2) }));
  readRunAndLog(v, log);
  const data = { stepName: STEP, workflowName: WORKFLOW, attempt: 2, error: await errorPayload(new errs.LockLostError('db', 7, new Date(lease))) };
  const [w] = v.calls(call.create('step_failed', data));
  v.answer(w, eventResult(event('step_failed', data, NOW + 1)));
  wake(v);
  v.stepLog('warn', 'Step retry not run: the lease of a lock slot the run holds has passed', { stepName: STEP, attempt: 2, fencingToken: 7, leaseExpiresAt: new Date(lease).toISOString() });
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/spec9/step-delivery.js > lockLostAtRetry; step-executor.js > failStepForLostLock`);
}

// A step whose creation holds the SDK's placeholder for arguments that
// failed to serialize, left without its failure, fails with a
// SerializationError instead of running.
{
  const { unserializableStepInputPlaceholder } = await import(`${SDK}/@workflow/core/dist/runtime/unserializable-step.js`);
  const { formatSerializationError } = await import(`${SDK}/@workflow/core/dist/serialization/errors.js`);
  const input = b64(await ser.dehydrateStepArguments(unserializableStepInputPlaceholder(), RUN_ID, undefined, globalThis, false, true));
  const creation = event('step_created', { stepName: STEP, workflowName: WORKFLOW, input, inline: true, creatorMessageId: 'msg_0' }, CREATED);
  const v = new Vector('step-arguments-placeholder', "a step whose input is the placeholder of arguments that failed to serialize fails with a SerializationError without running", deliveryStart({ message: stepMessage(creation) }));
  const [start] = v.calls(call.create('step_started', { stepName: STEP, attempt: 1 }, { stepCreatedAt: CREATED }));
  v.answer(start, eventResult(started(1, NOW + 5)));
  const [k] = v.calls(call.key());
  v.answer(k, ok({ encryptionKey: null }));
  const { message, hint } = formatSerializationError('step arguments', undefined);
  const data = { stepName: STEP, workflowName: WORKFLOW, attempt: 1, error: await errorPayload(new errs.SerializationError(message, { hint })) };
  const [w] = v.calls(call.create('step_failed', data));
  v.answer(w, eventResult(event('step_failed', data, NOW + 6)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > isUnserializableStepInputPlaceholder`);
}

// With `WORKFLOW_OPTIMISTIC_BACKGROUND_START=1`, a plain first delivery
// (no log read) starts the body of a step that allows retries while its
// `step_started` is written; the outcome waits for the start. The core
// reads the run's key first, since the body's input needs it.
{
  const creation = created();
  const v = new Vector('step-optimistic-start', "a first delivery with optimistic background start runs the body while its start is written, and writes the outcome once the start committed", deliveryStart({ message: stepMessage(creation), optimizations: { optimisticBackgroundStart: true } }));
  const [k] = v.calls(call.key());
  v.answer(k, ok({ encryptionKey: null }));
  v.startStep({
    run: { runId: RUN_ID, workflowName: WORKFLOW, startedAt: RUN_STARTED, rootRunId: RUN_ID, url: '', encryption: false, streamPrefix: `${RUN_ID.replace('wrun_', 'strm_')}_user`, specVersion: 9 },
    stepId: STEP_ID, stepName: STEP, input: val(INPUT), attempt: 1, maxAttempts: 3, startedAt: NOW, inline: false,
  });
  const [start] = v.calls(call.create('step_started', { stepName: STEP, attempt: 1 }, { stepCreatedAt: CREATED }));
  // The body returns before its start's answer: the outcome waits for it.
  v.stepDone({ type: 'completed', output: val('[42]') });
  v.answer(start, eventResult(started(1, NOW + 5)));
  const [w] = v.calls(call.create('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }));
  v.answer(w, eventResult(event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, NOW + 6)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE} (forceOptimisticStart: isOptimisticBackgroundStartEnabled); runtime/spec9/step-executor.js > executeStep (reconcileOptimisticStart)`);
}
// A start the World refuses discards the body's outcome, and the refusal
// ends the delivery as an awaited start's does.
{
  const creation = created();
  const v = new Vector('step-optimistic-start-refused', "a first delivery with optimistic background start whose start the World throttles drops the body's outcome and asks for the message again", deliveryStart({ message: stepMessage(creation), optimizations: { optimisticBackgroundStart: true } }));
  const [k] = v.calls(call.key());
  v.answer(k, ok({ encryptionKey: null }));
  v.startStep({
    run: { runId: RUN_ID, workflowName: WORKFLOW, startedAt: RUN_STARTED, rootRunId: RUN_ID, url: '', encryption: false, streamPrefix: `${RUN_ID.replace('wrun_', 'strm_')}_user`, specVersion: 9 },
    stepId: STEP_ID, stepName: STEP, input: val(INPUT), attempt: 1, maxAttempts: 3, startedAt: NOW, inline: false,
  });
  const [start] = v.calls(call.create('step_started', { stepName: STEP, attempt: 1 }, { stepCreatedAt: CREATED }));
  v.answer(start, { err: { code: 'resource_exhausted', message: 'slow down', sentinel: 'throttled', retryAfter: 2500 } });
  v.stepDone({ type: 'completed', output: val('[42]') });
  v.stepAttributes({ 'workflow.step.start_committed': false });
  v.done({ type: 'redeliver', after: 3000 });
  v.turn.actions.at(-1).logs.push({ level: 'warn', message: START_REFUSED_WARNING, attributes: { workflowRunId: RUN_ID, stepId: STEP_ID, stepName: STEP, attempt: 1, message: 'slow down' } });
  v.turn.actions.at(-1).logs.push({ level: 'info', message: 'Throttled on step_started, deferring', attributes: { retryAfterSeconds: 3 } });
  v.write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > executeStep (reconcileOptimisticStart, startErrorToResult)`);
}
// `WORKFLOW_OPTIMISTIC_INLINE_START=0` wins over the background opt-in: the
// start is written before the body runs.
{
  const creation = created();
  const v = new Vector('step-optimistic-start-off', "a first delivery whose optimistic inline start is turned off writes its start before the body, whatever optimistic background start says", deliveryStart({ message: stepMessage(creation), optimizations: { optimisticBackgroundStart: true, optimisticInlineStart: false } }));
  startAttempt(v, 1, { stepCreatedAt: CREATED }, NOW + 5, NOW + 5, { key: true, runStartedAt: RUN_STARTED });
  v.stepDone({ type: 'completed', output: val('[42]') });
  const [w] = v.calls(call.create('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }));
  v.answer(w, eventResult(event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, NOW + 6)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime/constants.js > isOptimisticInlineStartExplicitlyDisabled`);
}

// A step message that carries the time to resume of the hook resume whose
// delivery dispatched it, as the SDK's resumeTimingForMessage forwards it:
// the first attempt reports it from its start's write and answer and when
// its code started, which the host reports with its outcome, as the SDK's
// step executor (computeResumeTtrAttributes, stepExecution 'dispatched').
{
  const { resumeTrackingFromMessage, computeResumeTtrAttributes } = await import(`${SDK}/@workflow/core/dist/runtime/resume-latency.js`);
  const hookResumeTiming = {
    resumeRequestedAtMs: NOW - 400, queuePublishRequestedAtMs: NOW - 380, strategy: 'sequential',
    consumerStartedAtMs: NOW - 300, replayStartedAtMs: NOW - 290, nextStepEncounteredAtMs: NOW - 280, setupSource: 'event_load',
  };
  const creation = created();
  const v = new Vector('step-resume-ttr', "a step message carrying a hook resume's timing reports its time to resume on the first attempt, as its code is about to run",
    deliveryStart({ message: stepMessage(creation, { hookResumeTiming }) }));
  const [start] = v.calls(call.create('step_started', { stepName: STEP, attempt: 1 }, { stepCreatedAt: CREATED }));
  const claimStarted = v.now;
  v.now = NOW + 3;
  v.answer(start, eventResult(started(1, NOW + 3)));
  const claimCompleted = v.now;
  const [k] = v.calls(call.key());
  v.now = NOW + 7;
  v.answer(k, ok({ encryptionKey: null }));
  v.startStep({
    run: { runId: RUN_ID, workflowName: WORKFLOW, startedAt: RUN_STARTED, rootRunId: RUN_ID, url: '', encryption: false, streamPrefix: `${RUN_ID.replace('wrun_', 'strm_')}_user`, specVersion: 9 },
    stepId: STEP_ID, stepName: STEP, input: val(INPUT), attempt: 1, maxAttempts: 3, startedAt: NOW + 3, inline: false,
  });
  const codeStartedAt = NOW + 8;
  const resumeAttributes = computeResumeTtrAttributes({
    tracking: resumeTrackingFromMessage(hookResumeTiming, 'dispatched'), attempt: 1,
    stepClaimStartedAtMs: claimStarted, stepClaimCompletedAtMs: claimCompleted, stepCodeStartedAtMs: codeStartedAt,
  });
  if (!resumeAttributes) throw new Error('the attempt reports the resume');
  v.now = NOW + 9;
  v.stepDone({ type: 'completed', output: val('[42]') }, codeStartedAt);
  v.stepAttributes(resumeAttributes);
  const [w] = v.calls(call.create('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }));
  v.answer(w, eventResult(event('step_completed', { stepName: STEP, workflowName: WORKFLOW, result: b64('devl[42]') }, NOW + 9)));
  wake(v);
  v.done({ type: 'ack' }).write(`${SDK_SOURCE}; runtime.js > resumeTrackingFromMessage; runtime/spec9/step-executor.js > reportResumeTtr; runtime/resume-latency.js > computeResumeTtrAttributes`);
}

// A step whose input fails to decrypt fails its attempt with the SDK's
// `RuntimeDecryptionError`, as executeStep hydrates the input in the
// attempt, and the step's retries retry it. The input is encrypted and the
// run has no key.
{
  const encrypted = b64(Buffer.concat([Buffer.from('encr'), Buffer.alloc(40, 7)]));
  const creation = event('step_created', { stepName: STEP, workflowName: WORKFLOW, input: encrypted }, CREATED);
  const v = new Vector('step-input-undecryptable', "a step whose input fails to decrypt fails its attempt with a RuntimeDecryptionError, which its retries retry", deliveryStart({ message: stepMessage(creation) }));
  const [start] = v.calls(call.create('step_started', { stepName: STEP, attempt: 1 }, { stepCreatedAt: CREATED }));
  v.answer(start, eventResult(started(1, NOW + 5)));
  const [k] = v.calls(call.key());
  v.answer(k, ok({ encryptionKey: null }));
  const failure = new errs.RuntimeDecryptionError('Encrypted data encountered but no encryption key is available. Encryption is not configured or no key was provided for this run.');
  const data = { stepName: STEP, attempt: 1, error: await errorPayload(failure), retryAfter: NOW + 1005 };
  const [w] = v.calls(call.create('step_retrying', data));
  v.answer(w, eventResult(event('step_retrying', data, NOW + 6)));
  wake(v);
  v.done({ type: 'redeliver', after: 1000 }).write(`${SDK_SOURCE}; runtime/spec9/step-executor.js > executeStep (hydrateStepArguments); serialization/encryption.js > decrypt`);
}

console.log('written', readdirSync(OUT).filter((f) => f.startsWith('step-')).length);
