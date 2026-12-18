// Measures the core in a JavaScript runtime: instantiation, the first
// delivery, and the cost of each call, with and without the host's codec.
// `clock` returns milliseconds; `settle` lets runtimes that freeze timers
// during execution (workerd) advance them.

import { decode as cborDecode, encode as cborEncode } from "cbor-x";
import { CBOR, Instance, JSON_FORMAT } from "./core.mjs";

const text = new TextEncoder();
const untext = new TextDecoder();

export async function probe(module, vectors, { clock, settle = async () => {}, budgetMs = 300, bench }) {
  const result = {};

  await settle();
  let t = clock();
  const instance = await Instance.create(module);
  await settle();
  result.instantiateMs = clock() - t;

  const scripts = vectors.map(script);
  const calls = scripts.reduce((sum, script) => sum + 1 + script.sends.length, 0);
  const encoded = encodeScripts(scripts);

  await settle();
  t = clock();
  replay(instance, encoded.cbor.slice(0, 1), CBOR);
  await settle();
  result.firstDeliveryMs = clock() - t;

  // The module speaks JSON only when built with it.
  const json = supports(instance, JSON_FORMAT);
  result.formats = json ? ["cbor", "json"] : ["cbor"];

  // Bytes already encoded: the core's own cost.
  if (json) result.coreJsonUsPerCall = await perCall(() => replay(instance, encoded.json, JSON_FORMAT), calls, { clock, settle, budgetMs });
  result.coreCborUsPerCall = await perCall(() => replay(instance, encoded.cbor, CBOR), calls, { clock, settle, budgetMs });

  // Encoding each input and decoding each output too, as a host does.
  if (json)
    result.hostJsonUsPerCall = await perCall(
      () => replayObjects(instance, scripts, JSON_FORMAT, (v) => text.encode(JSON.stringify(v)), (b) => JSON.parse(untext.decode(b))),
      calls,
      { clock, settle, budgetMs },
    );
  result.hostCborUsPerCall = await perCall(
    () => replayObjects(instance, scripts, CBOR, cborEncode, cborDecode),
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

  // An orchestrator delivery that replays a long log, whole: milliseconds per
  // delivery.
  if (bench) {
    const benchScripts = [script(bench)];
    const benchEncoded = encodeScripts(benchScripts);
    const perDelivery = async (round) => (await perCall(round, 1, { clock, settle, budgetMs })) / 1000;
    result.replayEvents = bench.script.find((step) => step.send?.input.result?.ok?.events)?.send.input.result.ok.events.data.length;
    result.replayCborMs = await perDelivery(() => replay(instance, benchEncoded.cbor, CBOR));
    if (json) result.replayJsonMs = await perDelivery(() => replay(instance, benchEncoded.json, JSON_FORMAT));
    result.replayHostCborMs = await perDelivery(() => replayObjects(instance, benchScripts, CBOR, cborEncode, cborDecode));
  }
  return result;
}

// The messages and commands of a vector, as the host sends them.
function script(vector) {
  return {
    start: vector.start,
    sends: vector.script
      .filter((step) => step.send || step.command || step.stepCommand)
      .map((step) =>
        step.send ? { send: step.send } : step.command ? { command: step.command } : { stepCommand: step.stepCommand },
      ),
  };
}

function encodeScripts(scripts) {
  const encodeAll = (encode) =>
    scripts.map((s) => ({
      start: encode(s.start),
      sends: s.sends.map((m) => Object.fromEntries(Object.entries(m).map(([kind, value]) => [kind, encode(value)]))),
    }));
  return { json: encodeAll((v) => text.encode(JSON.stringify(v))), cbor: encodeAll(cborEncode) };
}

function supports(instance, format) {
  const handle = instance.exports.wfn_delivery_new(format);
  if (handle === 0) return false;
  instance.exports.wfn_delivery_free(handle);
  return true;
}

function replay(instance, scripts, format) {
  for (const script of scripts) {
    const [session] = instance.start(script.start, format);
    for (const message of script.sends) deliver(session, message, (v) => v);
    session.free();
  }
}

function replayObjects(instance, scripts, format, encode, decode) {
  for (const script of scripts) {
    const [session, first] = instance.start(encode(script.start), format);
    decode(first);
    for (const message of script.sends) decode(deliver(session, message, encode));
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

// Sends one scripted message to a session through the call its kind uses.
function deliver(session, message, encode) {
  if (message.send) return session.send(encode(message.send));
  if (message.command) return session.command(encode(message.command));
  return session.stepCommand(encode(message.stepCommand));
}
