// Generates spec/vectors/world-remote/*.json: the World Remote protocol's
// encodings and a script of RPC calls a server answers, as
// spec/world-remote.md describes them. Values are written as JSON with
// markers for what JSON has no form of: {"$bytes": base64},
// {"$data": value} for bytes holding an event's data in CBOR, and
// {"$time": RFC 3339} for a time: CBOR tag 0, or tag 1 in event data.
import { mkdirSync, readdirSync, unlinkSync, writeFileSync } from 'node:fs';
import { Encoder, Tag } from 'cbor-x';
import { VECTORS } from './paths.mjs';

const OUT = `${VECTORS}/world-remote`;
const SOURCE = 'spec/world-remote.md';
const encoder = new Encoder({ useRecords: false, mapsAsObjects: true, tagUint8Array: false });

const vectors = [];
const vector = (file, body) => vectors.push({ file, body: { ...body, source: body.source ?? SOURCE } });

const bytes = (text) => ({ $bytes: Buffer.from(text, 'utf8').toString('base64') });
const data = (value) => ({ $data: value });
const time = (iso) => ({ $time: iso });

// toCBOR returns the CBOR value a marked JSON value stands for, in event data
// or outside it.
function toCBOR(value, inData = false) {
  if (Array.isArray(value)) return value.map((item) => toCBOR(item, inData));
  if (value && typeof value === 'object') {
    if ('$bytes' in value) return new Uint8Array(Buffer.from(value.$bytes, 'base64'));
    if ('$data' in value) return new Uint8Array(encoder.encode(toCBOR(value.$data, true)));
    if ('$time' in value) return inData ? new Date(value.$time) : new Tag(value.$time, 0);
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, toCBOR(item, inData)]));
  }
  return value;
}

const hex = (value) => Buffer.from(encoder.encode(toCBOR(value))).toString('hex');
const u32 = (n) => Buffer.from([(n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff]);
// frame returns a stream frame: u32 meta length, CBOR meta, u32 body length, body.
function frame(meta, body = Buffer.alloc(0)) {
  const encoded = Buffer.from(encoder.encode(toCBOR(meta)));
  return Buffer.concat([u32(encoded.length), encoded, u32(body.length), body]);
}
const chunkBody = (chunks) => Buffer.concat(chunks.flatMap((chunk) => [u32(chunk.length), Buffer.from(chunk, 'utf8')]));

// Encodings: a value and its CBOR. A reader decodes the CBOR to the value;
// a writer's encoding decodes to it too, though its bytes may differ.

const WIRE = [
  {
    file: 'wire-request',
    name: 'the body of a runs.get call',
    value: { runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX', resolveData: 'all' },
  },
  {
    file: 'wire-response',
    name: 'a response envelope with a run',
    value: {
      output: {
        runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX',
        workflowName: 'workflow//example.com/app//Order',
        status: 'completed',
        input: bytes('devl[[1]]'),
        output: bytes('devl[7]'),
        attributes: { Order_ID: '42' },
        specVersion: 9,
        createdAt: time('2025-03-26T10:15:05.076Z'),
        completedAt: time('2025-03-26T10:15:05.081Z'),
        startedAt: null,
      },
    },
  },
  {
    file: 'wire-empty-output',
    name: 'a method without output answers an empty map',
    value: { output: {} },
  },
  {
    file: 'wire-event',
    name: 'an event whose data is CBOR with a payload',
    value: {
      output: {
        runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX',
        eventId: 'evnt_00000000000000000000000003',
        eventType: 'step_completed',
        correlationId: 'step_01JQ8Z5K3MFYCPCM3H3DPQJ2AE',
        data: data({ stepName: 'step//./src/order//charge', result: bytes('devl[1]') }),
        createdAt: time('2025-03-26T10:15:05.076Z'),
        specVersion: 9,
      },
    },
  },
  {
    file: 'wire-event-time',
    name: 'an event whose data holds a time',
    value: {
      output: {
        runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX',
        eventId: 'evnt_00000000000000000000000004',
        eventType: 'wait_created',
        correlationId: 'wait_01JQ8Z5K3MFYCPCM3H3DPQJ2AE',
        data: data({ resumeAt: time('2025-03-26T10:20:05.076Z') }),
        createdAt: time('2025-03-26T10:15:05.076Z'),
        specVersion: 9,
      },
    },
  },
  {
    file: 'wire-handshake',
    name: 'a handshake',
    value: {
      output: {
        rpcVersion: 1,
        specVersion: 9,
        deploymentId: 'dpl_1',
        environment: 'production',
        capabilities: { hookRetention: { active: true }, atomicStartHook: { active: true }, maxConcurrency: true, inBandFence: true, hookForceClaim: true },
        features: {
          analytics: true,
          setAttributes: true,
          deleteData: false,
          regionalRunIds: false,
          maxQueueDelayMs: 0,
          getMany: true,
          cancelMany: false,
          eventsFeed: true,
        },
      },
    },
  },
  {
    file: 'wire-queue',
    name: 'the body of a queue.queue call, its message and options passed through',
    value: {
      queueName: '__wkf_workflow_order',
      message: {
        runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX',
        runSpecVersion: 9,
        runInput: { input: bytes('devl[[1]]'), deploymentId: 'dpl_a', workflowName: 'order', specVersion: 9 },
      },
      opts: { deploymentId: 'dpl_a', specVersion: 9 },
    },
  },
  {
    file: 'wire-lock-tick',
    name: 'the body of a locks.tick call',
    value: { id: 'tick_order', deploymentId: 'dpl_a' },
  },
  {
    file: 'wire-lock-tick-result',
    name: 'a lock tick that hands a slot over and names the next tick',
    value: {
      output: {
        lockHandoffs: [{ runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX', correlationId: 'lock_a', fencingToken: 2, workflowName: 'order', deploymentId: 'dpl_a' }],
        next: { id: 'tick_order', at: time('2025-03-26T10:15:10.000Z') },
      },
    },
  },
  {
    file: 'wire-error',
    name: 'an error with details and another error in its chain',
    value: {
      error: {
        code: 'conflict',
        message: 'workflow: hook token is already in use',
        sentinel: 'hook_conflict',
        details: { token: 'tok_1', runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY' },
        conflictingRunId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY',
        also: [{ sentinel: 'entity_conflict' }],
      },
    },
  },
];
for (const { file, name, value } of WIRE) {
  vector(file, { name, kind: 'remoteWire', value, cbor: hex(value) });
}

// Errors: an RPC error and the error a client reports for it.

const ERRORS = [
  {
    file: 'error-run-not-found',
    name: 'a missing run',
    error: { code: 'not_found', message: 'workflow: run not found', sentinel: 'run_not_found' },
    expect: { name: 'WorkflowRunNotFoundError', code: 'not_found', status: 404 },
  },
  {
    file: 'error-hook-not-found',
    name: 'a missing hook names its token',
    error: { code: 'not_found', message: 'workflow: hook not found', sentinel: 'hook_not_found', details: { token: 'tok_1' } },
    expect: { name: 'HookNotFoundError', code: 'not_found', status: 404, fields: { token: 'tok_1' } },
  },
  {
    file: 'error-hook-conflict',
    name: 'a hook conflict names the run holding the token',
    error: {
      code: 'conflict',
      message: 'workflow: hook token is already in use',
      sentinel: 'hook_conflict',
      details: { token: 'tok_1', runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY' },
      conflictingRunId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY',
    },
    expect: { name: 'HookConflictError', code: 'conflict', status: 409, fields: { token: 'tok_1', conflictingRunId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY' } },
  },
  {
    file: 'error-in-band-superseded',
    name: 'an in-band write behind the log carries its counts and status 412',
    error: { code: 'conflict', message: 'workflow: in-band write superseded', sentinel: 'in_band_superseded', sdkCode: 'in-band-superseded', status: 412, details: { seq: 7, seqInBand: 4 } },
    expect: { name: 'InBandSupersededError', code: 'in-band-superseded', status: 412, fields: { seq: 7, seqInBand: 4 } },
  },
  {
    file: 'error-throttled',
    name: 'a throttled call says how long to wait in seconds, rounded up',
    error: { code: 'resource_exhausted', message: 'workflow: throttled', sentinel: 'throttled', retryAfter: 1_500_000_000 },
    expect: { name: 'ThrottleError', code: 'resource_exhausted', status: 429, fields: { retryAfter: 2 } },
  },
  {
    file: 'error-run-expired',
    name: 'an expired run names its status and expiry',
    error: {
      code: 'conflict',
      message: 'workflow: run expired',
      sentinel: 'run_expired',
      sdkCode: 'run-expired',
      status: 410,
      details: { runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX', runStatus: 'completed', expiredAt: time('2025-03-27T10:15:05Z') },
    },
    expect: { name: 'RunExpiredError', code: 'run-expired', status: 410, fields: { runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX', runStatus: 'completed', expiredAt: '2025-03-27T10:15:05.000Z' } },
  },
  {
    file: 'error-wait-completion-in-band-only',
    name: 'a wait completed out of band',
    error: { code: 'conflict', message: 'workflow: a wait is completed in band', sentinel: 'wait_completion_out_of_band', sdkCode: 'wait-completion-in-band-only' },
    expect: { name: 'WorkflowWorldError', code: 'wait-completion-in-band-only', status: 409 },
  },
  {
    file: 'error-lock-not-held',
    name: 'a lock release refused for good',
    error: { code: 'invalid_argument', message: 'workflow: the lock is not held', sentinel: 'lock-not-held', sdkCode: 'lock-not-held', status: 422 },
    expect: { name: 'WorkflowWorldError', code: 'lock-not-held', status: 422 },
  },
  {
    file: 'error-usage-unavailable',
    name: 'usage a World cannot count',
    error: { code: 'unimplemented', message: 'workflow: run usage is unavailable', sentinel: 'usage_unavailable', sdkCode: 'USAGE_UNAVAILABLE' },
    expect: { code: 'USAGE_UNAVAILABLE', status: 501 },
  },
  {
    file: 'error-usage-read-failed',
    name: 'usage that failed to count, named after another error in its chain',
    error: {
      code: 'deadline_exceeded',
      message: 'workflow: run usage could not be read: context deadline exceeded',
      sentinel: 'deadline_exceeded',
      also: [{ sentinel: 'usage_read_failed' }],
    },
    expect: { code: 'USAGE_READ_FAILED', status: 504 },
  },
  {
    file: 'error-unknown-method',
    name: 'an unknown method has no sentinel',
    error: { code: 'invalid_argument', message: 'workflow: invalid RPC request: unknown method "runs.nope"' },
    expect: { code: 'invalid_argument', status: 400 },
  },
];
for (const { file, name, error, expect } of ERRORS) {
  vector(file, { name, kind: 'remoteError', error, cbor: hex({ error }), expect });
}

// Stream reads: a body split into network reads, and what a reader makes
// of it.

{
  const body = Buffer.concat([
    frame({ type: 'chunks', index: 1, numChunks: 2 }, chunkBody(['b', 'cd'])),
    frame({ type: 'ping' }),
    frame({ type: 'chunks', index: 3, numChunks: 1 }, chunkBody(['e'])),
    frame({ type: 'end' }),
  ]);
  vector('stream-read', {
    name: 'chunks across split and packed reads, a ping and the end',
    kind: 'remoteStreamRead',
    startIndex: 1,
    reads: [body.subarray(0, 3), body.subarray(3, 30), body.subarray(30)].map((part) => part.toString('hex')),
    expect: { chunks: [{ index: 1, data: 'b' }, { index: 2, data: 'cd' }, { index: 3, data: 'e' }], end: 'end' },
  });
}
{
  const body = Buffer.concat([
    frame({ type: 'chunks', index: 0, numChunks: 1 }, chunkBody(['a'])),
    frame({ type: 'error', error: { code: 'not_found', message: 'workflow: stream expired', sentinel: 'stream_expired', sdkCode: 'stream-expired', status: 410 } }),
  ]);
  vector('stream-read-error', {
    name: 'an error frame ends the read with the RPC error',
    kind: 'remoteStreamRead',
    startIndex: 0,
    reads: [body.toString('hex')],
    expect: { chunks: [{ index: 0, data: 'a' }], end: 'error', error: { code: 'not_found', sentinel: 'stream_expired', sdkCode: 'stream-expired' } },
  });
}
{
  const first = frame({ type: 'chunks', index: 0, numChunks: 2 }, chunkBody(['a', 'b']));
  const second = Buffer.concat([frame({ type: 'chunks', index: 2, numChunks: 1 }, chunkBody(['c'])), frame({ type: 'end' })]);
  vector('stream-read-resume', {
    name: 'a body cut off mid-frame is read again from the next chunk',
    kind: 'remoteStreamRead',
    startIndex: 0,
    reads: [first.toString('hex'), first.subarray(0, 5).toString('hex')],
    reconnect: { startIndex: 2, reads: [second.toString('hex')] },
    expect: { chunks: [{ index: 0, data: 'a' }, { index: 1, data: 'b' }, { index: 2, data: 'c' }], end: 'end' },
  });
}

// Event feeds: a run's events framed as a stream read is, split into
// network reads, and what a reader makes of them.

const FEED_RUN = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX';
const FEED_STEP = 'step_01JQ8Z5K3MFYCPCM3H3DPQJ2AE';
const feedEvent = (n, eventType, fields = {}) => ({
  runId: FEED_RUN,
  eventId: `evnt_${String(n).padStart(26, '0')}`,
  eventType,
  ...fields,
  createdAt: time('2025-03-26T10:15:05.076Z'),
  specVersion: 9,
});
const eventsFrame = (events) => frame({ type: 'events' }, Buffer.from(encoder.encode(toCBOR(events))));
const STEP_STARTED = feedEvent(3, 'step_started', { correlationId: FEED_STEP, data: data({ attempt: 1 }) });
const STEP_COMPLETED = feedEvent(4, 'step_completed', {
  correlationId: FEED_STEP,
  data: data({ stepName: 'step//./src/order//charge', result: bytes('devl[1]') }),
});
const RUN_CANCELLED = feedEvent(5, 'run_cancelled');
const feedExpect = (...events) => events.map(({ eventId, eventType }) => ({ eventId, eventType }));
{
  const body = Buffer.concat([
    eventsFrame([STEP_STARTED]),
    frame({ type: 'ping' }),
    eventsFrame([STEP_COMPLETED, RUN_CANCELLED]),
    frame({ type: 'end' }),
  ]);
  vector('events-feed', {
    name: 'events across split and packed reads, a ping and the end',
    kind: 'remoteEventsFeed',
    afterSlot: 2,
    reads: [body.subarray(0, 5), body.subarray(5, 60), body.subarray(60)].map((part) => part.toString('hex')),
    expect: { events: feedExpect(STEP_STARTED, STEP_COMPLETED, RUN_CANCELLED), end: 'end' },
  });
}
{
  const second = eventsFrame([STEP_COMPLETED]);
  const body = Buffer.concat([eventsFrame([STEP_STARTED]), second.subarray(0, second.length - 20)]);
  vector('events-feed-cut-off', {
    name: 'a body cut off without the end or an error ends the feed',
    kind: 'remoteEventsFeed',
    afterSlot: 2,
    reads: [body.toString('hex')],
    expect: { events: feedExpect(STEP_STARTED), end: 'cutOff' },
  });
}
{
  const body = Buffer.concat([
    eventsFrame([STEP_STARTED]),
    frame({ type: 'error', error: { code: 'not_found', message: 'workflow: run not found', sentinel: 'run_not_found' } }),
  ]);
  vector('events-feed-error', {
    name: 'an error frame ends the feed with the RPC error',
    kind: 'remoteEventsFeed',
    afterSlot: 2,
    reads: [body.toString('hex')],
    expect: { events: feedExpect(STEP_STARTED), end: 'error', error: { code: 'not_found', sentinel: 'run_not_found' } },
  });
}

// Deliveries: what a World sends a JavaScript app's flow route, and how the
// route answers.

vector('delivery', {
  name: 'a flow delivery and the route answering it',
  kind: 'remoteDelivery',
  request: {
    method: 'POST',
    headers: {
      authorization: 'Bearer secret',
      'content-type': 'application/json',
      'x-vqs-queue-name': '__wkf_workflow_order',
      'x-vqs-message-id': 'msg_1',
      'x-vqs-message-attempt': '2',
      'x-vqs-message-delivery-count': '3',
      'x-vqs-message-created-at': '2025-03-26T10:15:05.076Z',
    },
    body: '{"runId":"wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX","traceCarrier":{"traceparent":"00-x"},"input":{"__type":"Uint8Array","data":"AQID"}}',
  },
  token: 'secret',
  prefix: '__wkf_workflow_',
  expect: {
    message: { runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX', traceCarrier: { traceparent: '00-x' }, input: { $bytes: 'AQID' } },
    metadata: { queueName: '__wkf_workflow_order', messageId: 'msg_1', attempt: 2 },
  },
  outcomes: [
    { handler: { timeoutSeconds: 5 }, status: 200, body: { timeoutSeconds: 5 } },
    { handler: null, status: 200, body: { ok: true } },
    { throws: true, status: 500 },
  ],
});
// A run's message as a flow route receives it, as the Workflow SDK's JSON
// transport writes it: byte values as Uint8Array markers and the start hook's
// date as JSON.stringify writes a Date.
const uint8Array = (text) => ({ __type: 'Uint8Array', data: Buffer.from(text, 'utf8').toString('base64') });
vector('queue-message', {
  name: 'a run message with every field a runtime reads, as a flow route receives it',
  kind: 'queueMessage',
  queueName: '__wkf_workflow_order',
  message: JSON.parse(
    JSON.stringify({
      runId: 'wrun_1',
      stepId: 'step_1',
      stepName: 'charge',
      stepAttempt: 2,
      stepResent: true,
      stepCreatedAt: 1700000000123,
      deploymentMismatchRetryCount: 1,
      replayDivergence: { eventId: '', count: 3 },
      runSpecVersion: 9,
      completeWaits: ['wait_1'],
      recovery: true,
      waitContinuation: { correlationId: 'wait_2', attempt: 1, resumeAtMs: 1700000001000 },
      runInput: {
        input: uint8Array('input'),
        deploymentId: 'dpl_1',
        workflowName: 'order',
        specVersion: 9,
        attributes: { tier: 'gold' },
        startHook: { token: 'token_1', hookId: 'hook_1', tokenRetentionUntil: new Date(1700000002000), metadata: uint8Array('meta') },
        environment: 'production',
      },
      traceCarrier: { traceparent: '00-1' },
    }),
  ),
});
vector('delivery-refused', {
  name: 'deliveries the route refuses',
  kind: 'remoteDeliveryRefused',
  token: 'secret',
  prefix: '__wkf_workflow_',
  cases: [
    { method: 'GET', headers: {}, status: 405 },
    { method: 'POST', headers: { 'x-vqs-queue-name': '__wkf_workflow_order', 'x-vqs-message-id': 'msg_1' }, status: 401 },
    { method: 'POST', headers: { authorization: 'Bearer wrong', 'x-vqs-queue-name': '__wkf_workflow_order', 'x-vqs-message-id': 'msg_1' }, status: 401 },
    { method: 'POST', headers: { authorization: 'Bearer secret', 'x-vqs-message-id': 'msg_1' }, status: 400 },
    { method: 'POST', headers: { authorization: 'Bearer secret', 'x-vqs-queue-name': '__wkf_step_x', 'x-vqs-message-id': 'msg_1' }, status: 400 },
  ],
});

// Scripts: RPC calls a server answers, against a new, empty World. An
// expected output matches when every key it names matches; {"$any": true}
// matches any value, {"$capture": name} matches any value and names it, and
// {"$var": name} stands for a captured value in later calls.

const RUN_INPUT = bytes('devl[[1]]');
const any = { $any: true };

vector('script-handshake', {
  name: 'the handshake and the deployment',
  kind: 'remoteScript',
  script: [
    {
      call: { method: 'world.spec' },
      output: {
        rpcVersion: 1,
        specVersion: any,
        deploymentId: { $capture: 'deployment' },
        environment: any,
        capabilities: any,
        // A Spec leaves out the features that are off.
        features: any,
      },
    },
    { call: { method: 'world.getDeploymentId' }, output: { $var: 'deployment' } },
    { call: { method: 'world.resolveLatestDeploymentId' }, output: any },
    { call: { method: 'world.createRunId', input: { region: '' } }, output: { $capture: 'run' } },
    { call: { method: 'world.createRunId', input: { region: '', runId: { $var: 'run' } } }, output: { $var: 'run' } },
  ],
});

vector('script-refusals', {
  name: 'requests a server refuses',
  kind: 'remoteScript',
  script: [
    { call: { method: 'world.spec', rpcVersion: 2 }, error: { code: 'invalid_argument' } },
    { call: { method: 'runs.nope', input: {} }, error: { code: 'invalid_argument' } },
    { call: { method: 'runs.get', input: { runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX' } }, error: { code: 'not_found', sentinel: 'run_not_found' } },
    { call: { method: 'hooks.getByToken', input: { token: 'tok_missing' } }, error: { code: 'not_found', sentinel: 'hook_not_found', details: { token: 'tok_missing' } } },
    { call: { method: 'analytics.usage.getRun', input: { runId: 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX' } }, error: { code: 'not_found', sentinel: 'run_not_found' } },
  ],
});

vector('script-run', {
  name: 'a run is created, started, writes a stream and completes',
  kind: 'remoteScript',
  script: [
    {
      call: { method: 'events.create', input: { runId: '', event: { eventType: 'run_created', data: data({ workflowName: 'order', input: RUN_INPUT }) } } },
      output: { run: { runId: { $capture: 'run' }, workflowName: 'order', status: 'pending', input: RUN_INPUT, createdAt: any }, event: { eventType: 'run_created' } },
    },
    { call: { method: 'runs.get', input: { runId: { $var: 'run' }, resolveData: 'none' } }, output: { runId: { $var: 'run' }, status: 'pending' } },
    {
      call: { method: 'events.create', input: { runId: { $var: 'run' }, event: { eventType: 'run_started' }, options: {} } },
      output: { event: { eventType: 'run_started', eventId: 'evnt_00000000000000000000000002' }, run: { status: 'running' } },
    },
    {
      call: {
        method: 'events.create',
        input: {
          runId: { $var: 'run' },
          event: { eventType: 'step_created', correlationId: 'step_a', data: data({ stepName: 'charge', input: { $bytes: 'AQID' } }) },
          options: {},
        },
      },
      output: { event: { eventType: 'step_created', correlationId: 'step_a', data: data({ stepName: 'charge', input: { $bytes: 'AQID' } }) }, step: { stepId: 'step_a', stepName: 'charge', status: 'pending' } },
    },
    { call: { method: 'steps.get', input: { runId: { $var: 'run' }, stepId: 'step_a' } }, output: { stepName: 'charge', status: 'pending' } },
    { call: { method: 'streams.writeMulti', input: { runId: { $var: 'run' }, name: 'out', chunks: [bytes('ab'), bytes('c')] } }, output: {} },
    {
      call: { method: 'streams.getChunks', input: { runId: { $var: 'run' }, name: 'out', startIndex: 1 } },
      output: { data: [{ index: 1, data: bytes('c') }], hasMore: false, done: false },
    },
    { call: { method: 'streams.close', input: { runId: { $var: 'run' }, name: 'out' } }, output: {} },
    { call: { method: 'streams.getInfo', input: { runId: { $var: 'run' }, name: 'out' } }, output: { tailIndex: 1, done: true } },
    { call: { method: 'streams.list', input: { runId: { $var: 'run' } } }, output: ['out'] },
    {
      call: { method: 'events.create', input: { runId: { $var: 'run' }, event: { eventType: 'run_completed', data: data({ output: { $bytes: 'Bw==' } }) }, options: {} } },
      output: { run: { status: 'completed' } },
    },
    {
      call: { method: 'runs.waitForTerminalStatus', input: { runId: { $var: 'run' }, timeout: 1_000_000_000 } },
      output: { status: 'completed', completedAt: any },
    },
    {
      call: { method: 'events.listByCorrelationId', input: { runId: { $var: 'run' }, correlationId: 'step_a' } },
      output: { data: [{ eventType: 'step_created' }], hasMore: false },
    },
    {
      call: { method: 'analytics.usage.getRun', input: { runId: { $var: 'run' } } },
      output: {
        runId: { $var: 'run' },
        status: 'completed',
        workflowName: 'order',
        stepGroups: [{ stepName: 'charge', steps: 1, events: 1, created: 1, bytes: 3 }],
        streamBytes: 3,
      },
    },
  ],
});

vector('script-hook', {
  name: 'a hook is created, found by its token and received',
  kind: 'remoteScript',
  script: [
    { call: { method: 'events.create', input: { runId: '', event: { eventType: 'run_created', data: data({ workflowName: 'review' }) } } }, output: { run: { runId: { $capture: 'run' } } } },
    { call: { method: 'events.create', input: { runId: { $var: 'run' }, event: { eventType: 'run_started' }, options: {} } }, output: { run: { status: 'running' } } },
    {
      call: { method: 'events.create', input: { runId: { $var: 'run' }, event: { eventType: 'hook_created', correlationId: 'hook_a', data: data({ token: 'tok_review' }) }, options: {} } },
      output: { hook: { hookId: 'hook_a', token: 'tok_review' } },
    },
    { call: { method: 'hooks.getByToken', input: { token: 'tok_review' } }, output: { runId: { $var: 'run' }, hookId: 'hook_a' } },
    {
      call: {
        method: 'events.create',
        input: {
          runId: { $var: 'run' },
          event: { eventType: 'hook_received', correlationId: 'hook_a', data: data({ token: 'tok_review', payload: bytes('devl[true]') }) },
          options: {},
        },
      },
      output: { event: { eventType: 'hook_received', correlationId: 'hook_a' } },
    },
    {
      call: { method: 'events.listByCorrelationId', input: { runId: { $var: 'run' }, correlationId: 'hook_a' } },
      output: { data: [{ eventType: 'hook_created' }, { eventType: 'hook_received' }] },
    },
    { call: { method: 'events.create', input: { runId: { $var: 'run' }, event: { eventType: 'run_cancelled' }, options: {} } }, output: { run: { status: 'cancelled' } } },
    { call: { method: 'runs.get', input: { runId: { $var: 'run' } } }, output: { status: 'cancelled' } },
  ],
});

mkdirSync(OUT, { recursive: true });
for (const file of readdirSync(OUT)) unlinkSync(`${OUT}/${file}`);
for (const { file, body } of vectors) {
  const { name, source, kind, ...rest } = body;
  writeFileSync(`${OUT}/${file}.json`, `${JSON.stringify({ name, source, kind, ...rest }, null, 2)}\n`);
}
console.log(`wrote ${vectors.length} vectors to ${OUT}`);
