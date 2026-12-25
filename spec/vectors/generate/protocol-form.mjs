// Converts between the protocol's JSON, in which the World vectors are
// written, and what a Workflow SDK World sees, with the core's own protocol
// types (crates/protocol/examples/protocol_form.rs): a World call is played
// as the CBOR the core sends it in, decoded as a host decodes it, so its
// times reach the World as `Date`s, and the World's answers are written in
// the protocol's form, as the core reads them. So the vectors pin what the
// core makes of the SDK's World.
import { execFileSync } from 'node:child_process';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { decode } from '../../../js/index.mjs';

const ROOT = fileURLToPath(new URL('../../..', import.meta.url));
const TARGET = process.env.CARGO_TARGET_DIR ?? join(ROOT, 'target');
const ARGS = ['-q', '-p', 'workflow-native-protocol', '--features', 'cbor', '--example', 'protocol_form'];
execFileSync('cargo', ['build', ...ARGS], { cwd: ROOT, stdio: 'inherit' });
const BIN = join(TARGET, 'debug', 'examples', 'protocol_form');

function run(lines) {
  const out = execFileSync(BIN, { input: lines.join('\n') + '\n', encoding: 'utf8', maxBuffer: 1 << 28 });
  return out.trimEnd().split('\n').map((line) => JSON.parse(line));
}

/**
 * Returns a World call, written in the protocol's JSON, as a host hands it
 * to the World: decoded from the CBOR the core sends it in.
 *
 * @param {{method: string, input: any}} call
 */
export function asSent(call) {
  const [{ cbor }] = run([JSON.stringify({ call }, replacer)]);
  return decode(Buffer.from(cbor, 'hex'));
}

/**
 * Rewrites each script entry's `result` in the protocol's form: a `call`'s
 * as a World call's answer, a `client`'s as a client call's.
 *
 * @param {Array<{call?: any, client?: any, result: any}>} script
 */
export function inProtocolForm(script) {
  const entries = script.filter((entry) => entry.result !== undefined && entry.result.ok !== 'done');
  if (entries.length === 0) return script;
  const answers = run(entries.map((entry) => JSON.stringify({ [entry.client ? 'client' : 'world']: entry.result }, replacer)));
  entries.forEach((entry, index) => {
    entry.result = answers[index];
  });
  return script;
}

/** Writes bytes as base64, as the protocol's JSON does. */
export function replacer(key, value) {
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value && value.type === 'Buffer' && Array.isArray(value.data)) return Buffer.from(value.data).toString('base64');
  return value;
}
