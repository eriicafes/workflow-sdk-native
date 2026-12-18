// Generates spec/vectors/payload and spec/vectors/errors with the SDK's
// serializer, compression and encryption.
import { writeFileSync, mkdirSync, readdirSync, unlinkSync } from 'node:fs';
import { SDK, VECTORS } from './paths.mjs';
import { seededBytes } from './seeded.mjs';
const OUT = VECTORS;
const ser = await import(`${SDK}/@workflow/core/dist/serialization.js`);
const errs = await import(`${SDK}/@workflow/errors/dist/index.js`);
const SOURCE = '@workflow/core 5.13.0 and devalue 6.0.4';
const hex = (b) => Buffer.from(b).toString('hex');
const enc = new TextEncoder();
const devl = (s) => ser.encodeWithFormatPrefix('devl', typeof s === 'string' ? enc.encode(s) : s);

for (const dir of ['payload', 'errors']) {
  mkdirSync(`${OUT}/${dir}`, { recursive: true });
  for (const f of readdirSync(`${OUT}/${dir}`)) unlinkSync(`${OUT}/${dir}/${f}`);
}
const write = (dir, file, v) => writeFileSync(`${OUT}/${dir}/${file}.json`, JSON.stringify({ ...v, source: SOURCE }, null, 2) + '\n');

const runKey = Uint8Array.from({ length: 32 }, (_, i) => i);
const otherKey = Uint8Array.from({ length: 32 }, (_, i) => 255 - i);
const keys = await ser.deriveRunPayloadKeys(runKey);
const publicKey = new Uint8Array(keys.keyPair.publicKey);
write('payload', 'run-keys', { name: "a run key's public key", kind: 'runKeys', runKey: hex(runKey), publicKey: hex(publicKey) });

// Opening: stored bytes and the devalue text they hold.
const small = '["small"]';
const large = JSON.stringify(['a'.repeat(4096)]);
const open = async (file, name, data, opts = {}) =>
  write('payload', file, { name, kind: 'open', ...(opts.key ? { runKey: hex(opts.key) } : {}), payload: hex(data), ...(opts.error ? { error: opts.error } : { text: opts.text }) });
await open('open-devalue', 'devalue text', devl(small), { text: small });
await open('open-zstd', 'zstd-compressed devalue text', await ser.compress(devl(large), 'zstd'), { text: large });
await open('open-gzip', 'gzip-compressed devalue text', await ser.compress(devl(large), 'gzip'), { text: large });
await open('open-encrypted', 'compressed, then encrypted with the run key', await ser.encrypt(await ser.compress(devl(large), 'zstd'), keys), { key: runKey, text: large });
await open('open-sealed', "sealed to the run's public key", await ser.encrypt(devl(small), ser.sealTo(publicKey)), { key: runKey, text: small });
await open('open-sealed-gzip', "gzip-compressed, then sealed to the run's public key", await ser.encrypt(await ser.compress(devl(large), 'gzip'), ser.sealTo(publicKey)), { key: runKey, text: large });
// Refusals.
await open('refuse-short', 'too short for a prefix', enc.encode('dev'), { error: 'invalid' });
await open('refuse-unknown-prefix', 'an unknown prefix', enc.encode('abcd[1]'), { error: 'invalid' });
await open('refuse-uppercase-prefix', 'a prefix in the wrong case', enc.encode('DEVL[1]'), { error: 'invalid' });
await open('refuse-encrypted-without-key', 'encrypted, with no key', await ser.encrypt(devl(small), keys), { error: 'invalid' });
await open('refuse-encrypted-other-key', 'encrypted, opened with another run key', await ser.encrypt(devl(small), keys), { key: otherKey, error: 'invalid' });
await open('refuse-sealed-other-key', 'sealed, opened with another run key', await ser.encrypt(devl(small), ser.sealTo(publicKey)), { key: otherKey, error: 'invalid' });
const tampered = await ser.encrypt(devl(small), keys); tampered[tampered.length - 1] ^= 1;
await open('refuse-tampered', 'encrypted, with its tag altered', tampered, { key: runKey, error: 'invalid' });
const gz = await ser.compress(devl(large), 'gzip');
await open('refuse-double-compression', 'compressed twice', ser.encodeWithFormatPrefix('gzip', new Uint8Array(await new Response(new Blob([gz]).stream().pipeThrough(new CompressionStream('gzip'))).arrayBuffer())), { error: 'invalid' });
await open('refuse-compressed-outside-encryption', 'compressed outside its encryption', ser.encodeWithFormatPrefix('gzip', new Uint8Array(await new Response(new Blob([await ser.encrypt(devl(small), keys)]).stream().pipeThrough(new CompressionStream('gzip'))).arrayBuffer())), { key: runKey, error: 'invalid' });

// Wrapping: the outer layer the rules choose. Compressed and encrypted bytes
// differ between implementations, so only the layer is pinned; reopening the
// result must give the text back.
const wrap = async (file, name, body, compression, encryption) => {
  let data = await ser.compress(devl(body), compression === 'none' ? false : compression);
  if (encryption === 'run') data = await ser.encrypt(data, keys);
  if (encryption === 'sealed') data = await ser.encrypt(data, ser.sealTo(publicKey));
  const outer = new TextDecoder().decode(data.subarray(0, 4));
  const content = typeof body === 'string' ? { text: body } : { textHex: hex(body) };
  write('payload', file, { name, kind: 'wrap', ...content, compression, encryption, ...(encryption !== 'none' ? { runKey: hex(runKey) } : {}), outer });
};
const random = seededBytes(2048);
await wrap('wrap-none', 'no compression asked', large, 'none', 'none');
await wrap('wrap-zstd', 'zstd on text that compresses', large, 'zstd', 'none');
await wrap('wrap-gzip', 'gzip on text that compresses', large, 'gzip', 'none');
await wrap('wrap-under-threshold', 'text under 1 KiB is not compressed', small, 'zstd', 'none');
await wrap('wrap-incompressible', 'bytes that save under 5% are not compressed', random, 'zstd', 'none');
await wrap('wrap-encrypted', 'compressed, then encrypted', large, 'zstd', 'run');
await wrap('wrap-sealed', 'sealed to the public key', small, 'none', 'sealed');

// Errors the core writes, as devalue text.
// V8's stack without frames, as the core writes it, through the cause chain.
const noStack = (e) => { if (typeof e?.stack === 'string') Object.defineProperty(e, 'stack', { value: e.stack.split('\n').filter((l) => !l.startsWith('    at ')).join('\n'), writable: true, configurable: true, enumerable: false }); if (e?.cause instanceof Error) noStack(e.cause); return e; };
const named = (name, message) => noStack(Object.assign(new Error(message), { name }));
const errText = async (v) => new TextDecoder().decode((await ser.dehydrateRunError(v, 'wrun_x', undefined, globalThis, false)).subarray(4));
const errorVector = async (file, name, record, value) => write('errors', file, { name, kind: 'error', error: record, text: await errText(value) });
await errorVector('plain', 'an Error without a name of its own', { type: 'Error', message: 'boom' }, noStack(new Error('boom')));
await errorVector('named', 'an Error with a class name', { type: 'Error', name: 'CorruptedEventLogError', message: 'replay diverged three times' }, named('CorruptedEventLogError', 'replay diverged three times'));
await errorVector('fatal', 'a FatalError', { type: 'FatalError', message: 'Step "charge" exceeded max retries (3 retries)' }, noStack(new errs.FatalError('Step "charge" exceeded max retries (3 retries)')));
const fatal = noStack(new errs.FatalError('Workflow exceeded maximum queue deliveries (49/48)'));
fatal.cause = named('MaxDeliveriesExceededError', 'workflow: max deliveries exceeded');
await errorVector('fatal-with-cause', 'a FatalError with a cause', { type: 'FatalError', message: fatal.message, cause: { type: 'Error', name: 'MaxDeliveriesExceededError', message: 'workflow: max deliveries exceeded' } }, fatal);
const deep = named('A', 'a'); deep.cause = named('B', 'b'); deep.cause.cause = noStack(new errs.FatalError('c'));
await errorVector('cause-chain', 'a chain of three errors', { type: 'Error', name: 'A', message: 'a', cause: { type: 'Error', name: 'B', message: 'b', cause: { type: 'FatalError', message: 'c' } } }, deep);
const tricky = 'q"\\ <b>\n\t\u0001\u001f\u007f\u2028\u2029 é🚀';
await errorVector('escapes', 'a message with characters devalue escapes', { type: 'Error', message: tricky }, noStack(new Error(tricky)));
const conflict = noStack(new errs.HookConflictError('tok_1', 'wrun_2')); delete conflict.cause;
await errorVector('fields', 'an error type with fields of its own', { type: 'HookConflictError', message: conflict.message, fields: [['token', 'tok_1'], ['conflictingRunId', 'wrun_2']] }, conflict);
console.log(readdirSync(`${OUT}/payload`).length, 'payload vectors,', readdirSync(`${OUT}/errors`).length, 'error vectors');
