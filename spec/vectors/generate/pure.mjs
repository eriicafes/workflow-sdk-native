// Generates spec/vectors/pure: the core's pure functions (a queue's routing,
// stream names and frames, run keys, the payload envelope's compression
// choice, health checks), each a call and the reply every host's core
// gives, from the Workflow SDK's own code where it has the function.
import { writeFileSync, mkdirSync, readdirSync, unlinkSync } from 'node:fs';
import { hkdfSync } from 'node:crypto';
import { SDK, VECTORS } from './paths.mjs';

const OUT = `${VECTORS}/pure`;
mkdirSync(OUT, { recursive: true });
for (const f of readdirSync(OUT)) unlinkSync(`${OUT}/${f}`);

const ser = await import(`${SDK}/@workflow/core/dist/serialization.js`);
const { getWorkflowRunStreamId } = await import(`${SDK}/@workflow/core/dist/util.js`);
const { messageRunSpecVersion, QueuePayloadSchema } = await import(`${SDK}/@workflow/world/dist/queue.js`);

const b64 = (bytes) => Buffer.from(bytes).toString('base64');
const enc = new TextEncoder();
const devl = (text) => ser.encodeWithFormatPrefix('devl', enc.encode(text));
const write = (file, name, source, call, reply) =>
  writeFileSync(`${OUT}/${file}.json`, JSON.stringify({ name, source, kind: 'pure', call, reply }, null, 2) + '\n');

const RUN_ID = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX';

// Routing. The spec version is @workflow/world's messageRunSpecVersion; the
// gate and concurrency keys are the Local and Vercel Worlds' keys of a
// run's orchestrator messages and lock ticks.
{
  const SOURCE = '@workflow/world 5.5.1 queue.js > messageRunSpecVersion; @workflow/world-vercel queue concurrency keys; @workflow/world-local queue gates';
  const route = (file, name, message, specVersion, expect) => {
    QueuePayloadSchema.parse(message);
    const spec = message.__healthCheck || message.__lockTick ? undefined : messageRunSpecVersion(message);
    write(file, name, SOURCE, { type: 'route', message, ...(specVersion ? { specVersion } : {}) }, {
      type: 'route', ...expect, ...(spec !== undefined ? { specVersion: spec } : {}),
    });
  };
  const start = { runId: RUN_ID, runInput: { input: b64(devl('[]')), deploymentId: 'dpl_1', workflowName: 'order', specVersion: 9 } };
  route('route-start', "a run's start takes its run's gate and is never coalesced", start, undefined, { gateKey: RUN_ID, concurrencyKey: RUN_ID, coalescible: false });
  route('route-wake', "a run's wake takes its run's gate and may be coalesced", { runId: RUN_ID, runSpecVersion: 9 }, undefined, { gateKey: RUN_ID, concurrencyKey: RUN_ID, coalescible: true });
  route('route-wake-spec8', 'a run of spec 8 has no concurrency key', { runId: RUN_ID, runSpecVersion: 8 }, undefined, { gateKey: RUN_ID, coalescible: true });
  route('route-wake-opts-spec9', "a message's options name the run's spec when its fields do not", { runId: RUN_ID }, 9, { gateKey: RUN_ID, concurrencyKey: RUN_ID, coalescible: true });
  route('route-step', "a step's message runs beside any other", { runId: RUN_ID, runSpecVersion: 9, stepId: 'step_1', stepName: 'charge' }, undefined, { coalescible: false });
  route('route-hop', "an intermediate hop of a wait's timer runs beside any other", { runId: RUN_ID, runSpecVersion: 9, waitContinuation: { correlationId: 'wait_1', attempt: 0, resumeAtMs: 2, hopAtMs: 1 } }, undefined, { coalescible: false });
  route('route-wake-waits', "a wake naming the waits it completes is never coalesced", { runId: RUN_ID, runSpecVersion: 9, completeWaits: ['wait_1'] }, undefined, { gateKey: RUN_ID, concurrencyKey: RUN_ID, coalescible: false });
  route('route-lock-tick', 'a lock tick takes its tick\'s gate', { __lockTick: true, id: 'tick_1', deploymentId: 'dpl_1' }, undefined, { gateKey: 'lock-tick:tick_1', concurrencyKey: 'lock-tick:tick_1', coalescible: false });
  route('route-health-check', 'a health check runs beside any other', { __healthCheck: true, correlationId: 'c1' }, undefined, { coalescible: false });
}

// Stream names, as getWorkflowRunStreamId names them.
{
  const SOURCE = '@workflow/core 5.13.0 util.js > getWorkflowRunStreamId';
  for (const [file, name, namespace] of [
    ['stream-name-default', "a run's default stream", undefined],
    ['stream-name-namespace', 'a named stream, its name in base64url', 'logs/äöü?'],
  ]) {
    write(file, name, SOURCE, { type: 'streamName', runId: RUN_ID, ...(namespace ? { namespace } : {}) }, { type: 'name', name: getWorkflowRunStreamId(RUN_ID, namespace) });
  }
}

// Run keys: HKDF-SHA256 of a 32-byte key, zero salt, `<scope>|<runId>` as
// info, as @workflow/world-vercel's and @workflow/world-postgres's
// deriveRunKey derive them.
{
  const SOURCE = '@workflow/world-vercel encryption.js > deriveRunKey; @workflow/world-postgres encryption.js > deriveRunKey';
  const key = Uint8Array.from({ length: 32 }, (_, i) => i);
  for (const [file, scope] of [['derive-run-key-vercel', 'prj_1'], ['derive-run-key-postgres', 'workflow-postgres']]) {
    const derived = new Uint8Array(hkdfSync('sha256', key, new Uint8Array(32), `${scope}|${RUN_ID}`, 32));
    write(file, `a run's key under ${scope}`, SOURCE, { type: 'deriveRunKey', key: b64(key), scope, runId: RUN_ID }, { type: 'bytes', bytes: b64(derived) });
  }
  const keys = await ser.deriveRunPayloadKeys(key);
  write('public-key', "a run key's public key", '@workflow/core 5.13.0 sealed-box.js > deriveRunKeyPair', { type: 'publicKey', runKey: b64(key) }, { type: 'bytes', bytes: b64(new Uint8Array(keys.keyPair.publicKey)) });
}

// Stream frames: a big-endian u32 length, then the value's payload, never
// compressed. Unprotected frames are the same bytes from every host.
{
  const SOURCE = '@workflow/core 5.13.0 serialization.js > getSerializeStream, getDeserializeStream';
  const frame = (payload) => { const out = Buffer.alloc(4 + payload.length); out.writeUInt32BE(payload.length); Buffer.from(payload).copy(out, 4); return out; };
  const one = devl('["a"]');
  const two = devl('[2]');
  write('frame-write', 'a value written as one unprotected frame', SOURCE, { type: 'writeFrame', value: b64(one), entropy: b64(new Uint8Array(32)) }, { type: 'bytes', bytes: b64(frame(one)) });
  const joined = Buffer.concat([frame(one), frame(two), frame(one).subarray(0, 6)]);
  write('frame-read', 'whole frames are read, and the start of the next is left', SOURCE, { type: 'readFrames', bytes: b64(joined) }, { type: 'frames', values: [b64(one), b64(two)], rest: b64(frame(one).subarray(0, 6)) });
}

// The envelope's compression choice: none before spec 5 or below 1 KiB,
// and the host's codec otherwise when it saves 5%.
{
  const SOURCE = '@workflow/core 5.13.0 serialization/compression.js > compress';
  const small = devl('["small"]');
  write('wrap-small', 'a small value is not compressed', SOURCE, { type: 'wrap', value: b64(small), specVersion: 9, codec: 'zstd', entropy: b64(new Uint8Array(32)) }, { type: 'bytes', bytes: b64(small) });
  const large = devl(JSON.stringify(['a'.repeat(4096)]));
  write('wrap-spec4', 'a run of spec 4 takes no compression', SOURCE, { type: 'wrap', value: b64(large), specVersion: 4, codec: 'zstd', entropy: b64(new Uint8Array(32)) }, { type: 'bytes', bytes: b64(large) });
  write('wrap-gzip', 'gzip, as WORKFLOW_COMPRESSION_CODEC=gzip chooses', SOURCE, { type: 'wrap', value: b64(large), specVersion: 9, codec: 'gzip', entropy: b64(new Uint8Array(32)) }, { type: 'bytes', bytes: b64(await ser.compress(large, 'gzip')) });
  write('wrap-none', 'no compression, as WORKFLOW_DISABLE_COMPRESSION=1 chooses', SOURCE, { type: 'wrap', value: b64(large), specVersion: 9, codec: 'none', entropy: b64(new Uint8Array(32)) }, { type: 'bytes', bytes: b64(large) });
}

// A payload written into another run uses only the formats that run reads,
// as the SDK's writers detect them from the release and Node.js version its
// execution context records: compression only with a codec its runtime
// decodes, and encryption with its key only when it reads that.
{
  const SOURCE = '@workflow/core 5.13.0 capabilities.js > getRunCapabilities, getCompressionMode; runtime/resume-hook.js > resumeHook';
  const { getRunCapabilities, getCompressionMode } = await import(`${SDK}/@workflow/core/dist/capabilities.js`);
  const large = devl(JSON.stringify(['a'.repeat(4096)]));
  const runKey = { type: 'run', runKey: b64(new Uint8Array(32).fill(7)) };
  for (const [file, name, reader, protection] of [
    ['wrap-reader-unknown', 'a run that records no release reads no compressed payload', {}],
    ['wrap-reader-gzip', 'a run that records no Node.js version reads gzip', { workflowCoreVersion: '5.13.0' }],
    ['wrap-reader-zstd', 'a run whose Node.js has zstd reads zstd', { workflowCoreVersion: '5.13.0', nodeVersion: '24.12.0' }],
    ['wrap-reader-old-node', 'a run whose Node.js lacks zstd reads gzip', { workflowCoreVersion: '5.13.0', nodeVersion: '22.14.0' }],
    ['wrap-reader-unencrypted', 'a run of a release before encryption gets the payload unencrypted', { workflowCoreVersion: '4.1.0' }, runKey],
  ]) {
    const capabilities = getRunCapabilities(reader.workflowCoreVersion, reader.nodeVersion);
    const bytes = await ser.compress(large, getCompressionMode(capabilities));
    write(file, name, SOURCE, { type: 'wrap', value: b64(large), specVersion: 9, codec: 'zstd', ...(protection ? { protection } : {}), entropy: b64(new Uint8Array(32)), reader }, { type: 'bytes', bytes: b64(bytes) });
  }
}

// Health checks, from @workflow/core's own code. withHealthCheck's answer is
// read from the Response it constructs, its headers in the order it gives
// them; healthCheck runs against a World that records what it queues and
// serves the answer's stream from the vector's chunks.
{
  const { withHealthCheck, healthCheck } = await import(`${SDK}/@workflow/core/dist/runtime/helpers.js`);
  const versions = Object.getOwnPropertyDescriptor(process, 'versions');
  const answer = async (file, name, { method, url, specVersion, nodeVersion }) => {
    const RealResponse = globalThis.Response;
    let built;
    globalThis.Response = class extends RealResponse {
      constructor(body, init) { super(body, init); built = { body, init }; }
    };
    // getCurrentNodeVersion reads process.versions, and reads none on Bun.
    Object.defineProperty(process, 'versions', { ...versions, value: nodeVersion ? { node: nodeVersion } : { bun: '1.2.0' } });
    try {
      await withHealthCheck(async () => new RealResponse('handled'), specVersion)(new Request(`http://localhost${url}`, { method }));
    } finally {
      globalThis.Response = RealResponse;
      Object.defineProperty(process, 'versions', versions);
    }
    const response = built && {
      status: built.init.status,
      headers: Object.entries(built.init.headers).map(([name, value]) => ({ name, value })),
      ...(built.body !== null ? { body: built.body } : {}),
    };
    write(file, name, '@workflow/core 5.13.0 runtime/helpers.js > withHealthCheck', {
      type: 'withHealthCheck', method, url, ...(specVersion !== undefined ? { specVersion } : {}), ...(nodeVersion ? { nodeVersion } : {}),
    }, { type: 'response', ...(response ? { response } : {}) });
  };
  const FLOW = '/.well-known/workflow/v1/flow';
  await answer('with-health-check-get', 'a health check is answered with the JSON and the CORS headers', { method: 'GET', url: `${FLOW}?__health`, specVersion: 11, nodeVersion: '24.11.0' });
  await answer('with-health-check-post', 'a health check among other parameters, on a host not on Node.js', { method: 'POST', url: `${FLOW}?a=1&__health=1`, specVersion: 9 });
  await answer('with-health-check-default-spec', 'a World that declares no spec version answers with SPEC_VERSION_CURRENT', { method: 'GET', url: `${FLOW}?__health` });
  await answer('with-health-check-options', 'a preflight is answered with 204 and the CORS headers', { method: 'OPTIONS', url: `${FLOW}?__health`, specVersion: 9 });
  await answer('with-health-check-encoded', 'the parameter name is read form-decoded', { method: 'GET', url: '/api/flow?%5F%5Fhealth', specVersion: 9 });
  await answer('with-health-check-none', 'a request without the parameter is the route\'s', { method: 'POST', url: `${FLOW}?__healthy`, specVersion: 9 });

  const SOURCE = '@workflow/core 5.13.0 runtime/helpers.js > healthCheck';
  const CORRELATION_ID = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY';
  const run = async (options, chunks, timeout = 2000) => {
    const seen = {};
    const world = {
      createRunId: () => CORRELATION_ID,
      queue: async (queueName, message, opts) => { seen.queue ??= { queueName, message, opts }; return { messageId: 'msg_1' }; },
      streams: {
        get: async (runId, streamName) => {
          seen.stream ??= { runId, streamName };
          return new ReadableStream({ start(controller) { for (const chunk of chunks) controller.enqueue(chunk); controller.close(); } });
        },
      },
    };
    const result = await healthCheck(world, { ...options, timeout });
    return { seen, result };
  };

  // The probe.
  for (const [file, name, options] of [
    ['health-check-probe', 'a probe on the default queue', {}],
    ['health-check-probe-options', "a probe naming the run to create, the namespace and the deployment", { runId: RUN_ID, namespace: 'eve', deploymentId: 'dpl_1' }],
  ]) {
    const { seen } = await run(options, [enc.encode('{"healthy":true}')]);
    const { queueName, message, opts } = seen.queue;
    const cleanOpts = Object.fromEntries(Object.entries(opts).filter(([, v]) => v !== undefined));
    write(file, name, SOURCE, {
      type: 'healthCheck', correlationId: CORRELATION_ID,
      ...(options.runId ? { probeRunId: options.runId } : {}),
      ...(options.namespace ? { namespace: options.namespace } : {}),
      ...(options.deploymentId ? { deploymentId: options.deploymentId } : {}),
    }, { type: 'probe', queue: { queueName, message, opts: cleanOpts }, runId: seen.stream.runId, streamName: seen.stream.streamName });
  }

  // Reading the answer. A result healthCheck returns once it read the
  // chunks is parseHealthCheckResponse's, with its latency; chunks it can't
  // read leave it polling until it times out.
  const SOURCE_PARSE = '@workflow/core 5.13.0 runtime/helpers.js > healthCheck, parseHealthCheckResponse';
  const parse = async (file, name, texts) => {
    const chunks = texts.map((text) => (typeof text === 'string' ? enc.encode(text) : text));
    const { result } = await run({}, chunks, 300);
    let reply;
    if (result.error?.startsWith('Health check timed out')) reply = { type: 'healthCheckResult' };
    else {
      const { latencyMs, ...parsed } = result;
      reply = { type: 'healthCheckResult', result: parsed };
    }
    write(file, name, SOURCE_PARSE, { type: 'parseHealthCheckResponse', chunks: chunks.map(b64) }, reply);
  };
  const full = JSON.stringify({
    healthy: true, correlationId: CORRELATION_ID, specVersion: 11, workflowCoreVersion: '5.13.0', nodeVersion: '24.11.0',
    hookResumeInputVersion: 1, childRunCompletionVersion: 1, dynamicWorkflowVersion: 1, encryptionPublicKey: 'a2V5',
    capabilities: { locks: true, hookRetention: { active: true }, inBandFence: 'yes', future: true }, timestamp: 5,
  });
  await parse('parse-health-check-json', 'a JSON answer split across chunks, its capabilities read tolerantly', [full.slice(0, 40), full.slice(40)]);
  await parse('parse-health-check-minimal', 'fields of another type are left out', ['{"healthy":false,"specVersion":"9","nodeVersion":24,"capabilities":[1]}']);
  await parse('parse-health-check-bom', 'a leading byte order mark is dropped, as TextDecoder drops it', ['\ufeff{"healthy":true,"capabilities":{}}']);
  await parse('parse-health-check-text', "an older deployment's plain text reads as healthy", ['Workflow SDK "flow" endpoint is healthy']);
  await parse('parse-health-check-no-healthy', 'JSON without a boolean healthy holds no answer', ['{"healthy":"yes"}']);
  await parse('parse-health-check-not-object', 'JSON that is not an object holds no answer', ['"healthy"']);
  await parse('parse-health-check-empty', 'empty chunks hold no answer', [new Uint8Array(0)]);
  await parse('parse-health-check-no-chunks', 'no chunks hold no answer', []);
}
