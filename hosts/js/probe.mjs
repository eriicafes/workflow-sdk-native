// Measures the core in a JavaScript runtime: instantiation, the first
// delivery, and the cost of each call, with and without the host's codec.
// `clock` returns milliseconds; `settle` lets runtimes that freeze timers
// during execution (workerd) advance them.

import { decode as cborDecode, encode as cborEncode } from "cbor-x";
import { CBOR, Instance, JSON_FORMAT } from "./core.mjs";

// cbor-x writes integers past 32 bits, such as millisecond timestamps, as
// floats, which the core refuses; as BigInts it writes them as integers.
const cborInput = (value) => cborEncode(withBigInts(value));

function withBigInts(value) {
  if (typeof value === "number") return Number.isInteger(value) && Math.abs(value) > 0xffffffff ? BigInt(value) : value;
  if (Array.isArray(value)) return value.map(withBigInts);
  if (value && typeof value === "object") {
    const out = {};
    for (const key in value) out[key] = withBigInts(value[key]);
    return out;
  }
  return value;
}

const text = new TextEncoder();
const untext = new TextDecoder();

export async function probe(module, vectors, { clock, settle = async () => {}, budgetMs = 300 }) {
  const result = {};

  await settle();
  let t = clock();
  const instance = await Instance.create(module);
  await settle();
  result.instantiateMs = clock() - t;

  // The messages of every vector, as the host sends them.
  const scripts = vectors.map((vector) => ({
    start: vector.start,
    sends: vector.script.filter((step) => step.send).map((step) => step.send),
  }));
  const calls = scripts.reduce((sum, script) => sum + 1 + script.sends.length, 0);
  const encoded = {
    json: scripts.map((s) => ({ start: text.encode(JSON.stringify(s.start)), sends: s.sends.map((m) => text.encode(JSON.stringify(m))) })),
    cbor: scripts.map((s) => ({ start: cborInput(s.start), sends: s.sends.map((m) => cborInput(m)) })),
  };

  await settle();
  t = clock();
  replay(instance, encoded.json.slice(0, 1), JSON_FORMAT);
  await settle();
  result.firstDeliveryMs = clock() - t;

  // Bytes already encoded: the core's own cost.
  result.coreJsonUsPerCall = await perCall(() => replay(instance, encoded.json, JSON_FORMAT), calls, { clock, settle, budgetMs });
  result.coreCborUsPerCall = await perCall(() => replay(instance, encoded.cbor, CBOR), calls, { clock, settle, budgetMs });

  // Encoding each input and decoding each output too, as a host does.
  result.hostJsonUsPerCall = await perCall(
    () => replayObjects(instance, scripts, JSON_FORMAT, (v) => text.encode(JSON.stringify(v)), (b) => JSON.parse(untext.decode(b))),
    calls,
    { clock, settle, budgetMs },
  );
  result.hostCborUsPerCall = await perCall(
    () => replayObjects(instance, scripts, CBOR, cborInput, cborDecode),
    calls,
    { clock, settle, budgetMs },
  );

  const version = instance.exports.wfn_protocol_version;
  result.emptyCallNs =
    1000 *
    (await perCall(
      () => {
        for (let i = 0; i < 10000; i++) version();
      },
      10000,
      { clock, settle, budgetMs },
    ));
  result.callsPerRound = calls;
  return result;
}

function replay(instance, scripts, format) {
  for (const script of scripts) {
    const [session] = instance.start(script.start, format);
    for (const message of script.sends) session.send(message);
    session.free();
  }
}

function replayObjects(instance, scripts, format, encode, decode) {
  for (const script of scripts) {
    const [session, first] = instance.start(encode(script.start), format);
    decode(first);
    for (const message of script.sends) decode(session.send(encode(message)));
    session.free();
  }
}

// Runs round repeatedly for about budgetMs and returns microseconds per
// call.
async function perCall(round, callsPerRound, { clock, settle, budgetMs }) {
  round();
  let rounds = 1;
  for (;;) {
    await settle();
    const t = clock();
    for (let i = 0; i < rounds; i++) round();
    await settle();
    const elapsed = clock() - t;
    if (elapsed >= budgetMs) return (elapsed * 1000) / (rounds * callsPerRound);
    rounds *= elapsed > 0 ? Math.min(Math.ceil((budgetMs * 1.2) / elapsed), 16) : 16;
  }
}
