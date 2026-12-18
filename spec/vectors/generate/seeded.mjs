// Makes the randomness the payload generator and the SDK's encryption draw
// deterministic, so generating the vectors again writes the same bytes:
// getRandomValues and the X25519 keys of sealed boxes come from a SHA-256
// counter stream.
import { createHash, createPrivateKey } from 'node:crypto';

let counter = 0;
/** The next `length` bytes of the stream. */
export function seededBytes(length) {
  const out = new Uint8Array(length);
  for (let i = 0; i < length; i += 32) {
    const block = createHash('sha256').update(`workflow-native-vectors:${counter++}`).digest();
    out.set(block.subarray(0, Math.min(32, length - i)), i);
  }
  return out;
}

globalThis.crypto.getRandomValues = (array) => {
  const bytes = seededBytes(array.byteLength);
  new Uint8Array(array.buffer, array.byteOffset, array.byteLength).set(bytes);
  return array;
};

const subtle = globalThis.crypto.subtle;
const generateKey = subtle.generateKey.bind(subtle);
const X25519_PKCS8_PREFIX = Buffer.from('302e020100300506032b656e04220420', 'hex');
subtle.generateKey = async (algorithm, extractable, usages) => {
  if (algorithm?.name !== 'X25519') return generateKey(algorithm, extractable, usages);
  const der = Buffer.concat([X25519_PKCS8_PREFIX, seededBytes(32)]);
  const jwk = createPrivateKey({ key: der, format: 'der', type: 'pkcs8' }).export({ format: 'jwk' });
  const privateKey = await subtle.importKey('jwk', jwk, { name: 'X25519' }, extractable, usages);
  const publicKey = await subtle.importKey('jwk', { kty: jwk.kty, crv: jwk.crv, x: jwk.x }, { name: 'X25519' }, true, []);
  return { privateKey, publicKey };
};
