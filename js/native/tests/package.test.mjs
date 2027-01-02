// The package in Node: its module, codec and World adapter.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import zlib from "node:zlib";
import { decode, encode, Host, Instance, InstancePool, PROTOCOL_VERSION } from "@eriicafes/workflow-native";
import { loadModule } from "@eriicafes/workflow-native/module";
import { CORE_DIGEST } from "@eriicafes/workflow-native/digest";
import { describeWorld } from "@eriicafes/workflow-native/world";
import { build } from "esbuild";
import { completeStep, play, playSteps } from "./play.mjs";

const dir = new URL("../../../spec/vectors/delivery/", import.meta.url);
const vectors = readdirSync(dir)
  .sort()
  .map((name) => JSON.parse(readFileSync(new URL(name, dir), "utf8")));

test("the packaged module speaks the package's protocol version", async () => {
  const instance = await Instance.create(await loadModule());
  assert.equal(instance.protocolVersion(), PROTOCOL_VERSION);
});

test("a World's environment is what its getEnvironment returns", () => {
  assert.equal(describeWorld({ getEnvironment: () => "preview" }).environment, "preview");
  assert.equal(describeWorld({ getEnvironment: () => "" }).environment, undefined);
  assert.equal(describeWorld({}).environment, undefined);
});

test("the delivery vectors play through the package", async () => {
  const instance = await Instance.create(await loadModule());
  for (const vector of vectors) play(instance, vector);
});

test("the delivery vectors play side by side on one instance", async () => {
  const pool = new InstancePool();
  const [instance, again] = await Promise.all([pool.acquire(loadModule), pool.acquire(loadModule)]);
  assert.equal(instance, again);
  // Every vector advances one step in turn, all of their sessions open.
  let playing = vectors.map((vector) => playSteps(instance, vector));
  while (playing.length > 0) playing = playing.filter((steps) => !steps.next().done);
});

test("an instance describes a host once, and keeps the hosts used last", async () => {
  const instance = await Instance.create(await loadModule());
  const described = [];
  const describe = instance.exports.wdk_host_describe;
  instance.exports = { ...instance.exports, wdk_host_describe: (...args) => (described.push(args[0]), describe(...args)) };
  const start = encode(vectors[0].start);
  const hosts = Array.from({ length: 9 }, () => new Host(vectors[0].host));
  const [open] = instance.start(hosts[0], start);
  for (const host of [...hosts.slice(0, 8), hosts[0]]) instance.start(host, start)[0].free();
  assert.equal(described.length, 8);
  // A ninth host takes the place of the one used longest ago.
  instance.start(hosts[8], start)[0].free();
  instance.start(hosts[0], start)[0].free();
  assert.equal(described.length, 9);
  assert.ok(!instance.hosts.has(hosts[1]));
  assert.throws(() => instance.start(new Host({ registry: 1 }), start), { status: 1 });
  // A delivery goes on when its host is freed.
  for (const host of hosts.slice(1)) instance.start(host, start)[0].free();
  assert.ok(!instance.hosts.has(hosts[0]));
  assert.throws(() => open.feed(encode({ now: 0, answers: [] })), { status: 2 });
  open.free();
});

test("a released session takes no calls", async () => {
  const instance = await Instance.create(await loadModule());
  const [session] = instance.start(new Host(vectors[0].host), encode(vectors[0].start));
  session.free();
  session.free();
  assert.throws(() => session.feed(encode({ now: 0, answers: [] })), { status: 3 });
});

test("a pool opens an instance past 64 sessions, and keeps one when idle", async () => {
  const pool = new InstancePool();
  const taken = await Promise.all(Array.from({ length: 65 }, () => pool.acquire(loadModule)));
  assert.equal(new Set(taken).size, 2);
  for (const instance of taken) pool.release(instance);
  assert.ok(taken.includes(await pool.acquire(loadModule)));
  assert.equal(pool.held.size, 1);
});

// An instance whose feeds trap, with a panic's message or without one.
async function trapping(pool, message) {
  const instance = await pool.acquire(loadModule);
  const { exports } = instance;
  instance.exports = {
    ...exports,
    wdk_delivery_feed() {
      throw new WebAssembly.RuntimeError("unreachable");
    },
    wdk_panic_message() {
      const bytes = new TextEncoder().encode(message);
      const pointer = exports.wdk_alloc(bytes.length) >>> 0;
      new Uint8Array(exports.memory.buffer, pointer, bytes.length).set(bytes);
      return (BigInt(bytes.length) << 32n) | BigInt(pointer);
    },
  };
  return instance;
}

for (const [name, message] of [["panic", "workflow runtime panicked: boom"], ["trap", ""]]) {
  test(`after a ${name}, new sessions take another instance`, async () => {
    const pool = new InstancePool();
    const instance = await trapping(pool, message);
    assert.equal(await pool.acquire(loadModule), instance);
    const host = new Host(vectors[0].host);
    const start = encode(vectors[0].start);
    const [failing] = instance.start(host, start);
    const [other] = instance.start(host, start);
    assert.throws(() => failing.feed(encode({ now: 0, answers: [] })), message ? { status: 4, message } : /unreachable/);
    failing.free();
    // A panic leaves the other session going; a trap fails it.
    if (message) other.free();
    else assert.throws(() => other.command(encode({})), /another session's call trapped the core/);
    pool.release(instance);
    assert.notEqual(await pool.acquire(loadModule), instance);
    pool.release(instance);
    assert.equal(pool.held.has(instance), false);
  });
}

test("a run_created is decided through a call session", async () => {
  const instance = await Instance.create(await loadModule());
  const runId = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
  const event = {
    eventType: "run_created",
    specVersion: 9,
    data: { deploymentId: "dpl_1", workflowName: "order", input: new TextEncoder().encode("devl[1]") },
  };
  const [session, first] = instance.startCall(
    encode({
      protocolVersion: instance.protocolVersion(),
      call: { method: "events.create", input: { runId, event } },
      now: 1742984105076,
      transactions: { limits: { maxEvents: 25000, hookRetentionDays: 30 } },
    }),
  );
  let next = decode(first);
  while (next.type === "read") {
    next = decode(session.send(encode({ type: "matches", matches: next.lookups.map(() => ({ type: "none" })) })));
  }
  assert.equal(next.type, "commit");
  const { changes } = next;
  next = decode(session.send(encode({ type: "committed" })));
  session.free();
  assert.equal(changes.events[0].eventId, "evnt_00000000000000000000000001");
  assert.equal(changes.writes[0].type, "putRun");
  assert.equal(changes.writes[0].record.run.status, "pending");
  assert.equal(next.type, "done");
  assert.equal(next.result.ok.event.event.eventId, "evnt_00000000000000000000000001");
});

test("fields left undefined are left out", async () => {
  const instance = await Instance.create(await loadModule());
  const start = { ...vectors[0].start, limits: undefined, deploymentId: undefined };
  const host = new Host({ ...vectors[0].host, store: undefined, capabilities: { lockTicks: undefined } });
  const [session] = instance.start(host, encode(start));
  session.free();
});

test("Dates are written as the core's tag 1 times", () => {
  const at = new Date(1_742_984_105_076);
  const bytes = encode({ at, later: [at] });
  // Tag 1 (c1), epoch seconds as a float (fb), in both places.
  assert.equal(Buffer.from(bytes).toString("hex").split("c1fb41d9f8f4ea44dd2f").length, 3);
  assert.deepEqual(decode(bytes), { at, later: [at] });
});

const stepVector = JSON.parse(readFileSync(new URL("step-completes.json", dir), "utf8"));
const text = new TextEncoder().encode(JSON.stringify(Array.from({ length: 400 }, (_, i) => ({ item: i, name: `item ${i}` }))));
const devl = (bytes) => Buffer.concat([Buffer.from("devl"), bytes]);
const zstdLevel3 = { params: { [zlib.constants.ZSTD_c_compressionLevel]: 3 } };
const zstdInput = Buffer.concat([Buffer.from("zstd"), zlib.zstdCompressSync(devl(text), zstdLevel3)]);

test("payloads are compressed with node:zlib's zstd at the Workflow SDK's level", async () => {
  const instance = await Instance.create(await loadModule());
  const { stepInput, result } = completeStep(instance, stepVector, zstdInput, devl(text));
  assert.deepEqual(Buffer.from(stepInput), devl(text));
  assert.deepEqual(Buffer.from(result), zstdInput);
});

test("without the host's zstd, payloads are compressed with gzip and zstd opens with the module's decoder", async () => {
  const module = await loadModule();
  const imports = { wfn: { zstd_compress: () => -1, zstd_decompress: () => -1 } };
  const instance = new Instance((await WebAssembly.instantiate(module, imports)).exports);
  const { stepInput, result } = completeStep(instance, stepVector, zstdInput, devl(text));
  assert.deepEqual(Buffer.from(stepInput), devl(text));
  assert.equal(Buffer.from(result.subarray(0, 4)).toString(), "gzip");
  assert.deepEqual(zlib.gunzipSync(result.subarray(4)), devl(text));
});

test("the pure vectors answer through the package as through every host's core", async () => {
  const instance = await Instance.create(await loadModule());
  const dir = new URL("../../../spec/vectors/pure/", import.meta.url);
  const names = readdirSync(dir).sort();
  assert.ok(names.length > 0, "no pure vectors");
  // Byte strings as the vectors write them, in base64.
  const plain = (value) => {
    if (value instanceof Uint8Array) return Buffer.from(value).toString("base64");
    if (Array.isArray(value)) return value.map(plain);
    if (value && typeof value === "object") return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, plain(item)]));
    return value;
  };
  // A wrapped payload's compressed bytes are its codec's implementation's,
  // so a payload is compared by its format and the value it opens to.
  const open = (bytes) => decode(instance.pure(encode({ type: "open", payload: bytes }))).value;
  for (const name of names) {
    const vector = JSON.parse(readFileSync(new URL(name, dir), "utf8"));
    const reply = plain(decode(instance.pure(encode(vector.call))));
    if (vector.call.type === "wrap") {
      const [got, want] = [Buffer.from(reply.bytes, "base64"), Buffer.from(vector.reply.bytes, "base64")];
      assert.deepEqual(got.subarray(0, 4), want.subarray(0, 4), `${vector.name}: format`);
      assert.deepEqual(open(reply.bytes), open(vector.reply.bytes), `${vector.name}: value`);
      continue;
    }
    assert.deepEqual(reply, vector.reply, vector.name);
  }
});

test("the digest is the packaged module's", () => {
  const module = readFileSync(new URL("../core.wasm", import.meta.url));
  assert.equal(CORE_DIGEST, createHash("sha256").update(module).digest("hex"));
});

test("a bundle for Node holds the module only when it imports the loader", async () => {
  const bundle = async (code) => {
    const { metafile } = await build({
      stdin: { contents: code, resolveDir: fileURLToPath(new URL(".", import.meta.url)) },
      bundle: true,
      write: false,
      metafile: true,
      platform: "node",
      format: "esm",
      external: ["cbor-x"],
    });
    return Object.keys(metafile.inputs).some((name) => /module\/(node|import|fetch|precompiled)\.mjs$|core\.wasm$/.test(name));
  };
  const name = "@eriicafes/workflow-native";
  assert.equal(
    await bundle(`export * from "${name}"; export * from "${name}/world"; export * from "${name}/digest"; export * from "${name}/precompiled";`),
    false,
  );
  assert.equal(await bundle(`export * from "${name}/module";`), true);
});
