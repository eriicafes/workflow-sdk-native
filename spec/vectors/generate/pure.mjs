// Generates spec/vectors/pure: the core's pure functions (a queue's routing,
// stream names and frames, run keys, the payload envelope's compression
// choice), each a call and the reply every host's core gives, from the
// Workflow SDK's own code where it has the function.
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
