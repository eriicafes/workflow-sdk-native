// The World adapter: its World calls against a Workflow SDK World, the
// capabilities and features it reads from one, and its conversions.
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { encode, Instance } from "@workflow/native";
import { callWorld, capabilities, features, toProtocol, toWorld } from "@workflow/native/world";
import { parseWorldCapabilities, QueuePayloadSchema, WorkflowInvokePayloadSchema } from "@workflow/world";
import Ajv2020 from "ajv/dist/2020.js";

const schema = JSON.parse(readFileSync(new URL("../../spec/schema/protocol.json", import.meta.url), "utf8"));
const vectorDir = new URL("../../spec/vectors/delivery/", import.meta.url);
const firstVector = JSON.parse(readFileSync(new URL(readdirSync(vectorDir).sort()[0], vectorDir), "utf8"));

const runId = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
const createdAt = 1742984105076;

// A step's queue message as the core writes it.
const stepMessage = {
  runId,
  runSpecVersion: 9,
  stepId: "step_01JQ8Z5K3M4N5P6Q7R8S9T0VWX",
  stepName: "charge",
  stepAttempt: 1,
  stepCreatedEventId: "evnt_01JQ8Z5K3M4N5P6Q7R8S9T0VWX",
  stepCreatedAt: createdAt,
  runContext: { deploymentId: "dpl_1", specVersion: 9, startedAt: createdAt, rootRunId: runId },
  waitContinuation: { correlationId: "wait_1", attempt: 1, resumeAtMs: createdAt, hopAtMs: createdAt },
};

// A World with every capability and optional member the protocol names.
const fullWorld = {
  capabilities: {
    invoke: true,
    hookRetention: { active: true },
    atomicStartHook: { active: false },
    maxConcurrency: true,
    experimental_queueHold: true,
    inBandFence: true,
    consumedThrough: true,
    batchOutcomeBarrier: true,
    rateLimits: true,
    rateEventsInBatch: true,
    locks: true,
    lockTicks: true,
    hookResumeDedup: true,
    resolvedHookResume: true,
    hookForceClaim: true,
    deploymentAffinity: true,
    dynamicWorkflowCode: true,
  },
  analytics: { usage: {} },
  runs: { experimentalSetAttributes() {}, deleteDataMany() {}, getMany() {}, cancelMany() {} },
  events: { createBatch() {}, subscribe() {} },
  streams: { get() {} },
  regionForRunId() {},
  getManifest() {},
};

// Validates a value against a protocol type of the JSON schema, refusing
// fields the type doesn't name.
function validator(name) {
  const strict = structuredClone(schema);
  for (const def of [name, "Active"]) strict.$defs[def].additionalProperties = false;
  const ajv = new Ajv2020({ strict: false, validateFormats: false });
  return ajv.compile({ ...strict, $ref: `#/$defs/${name}` });
}

test("capabilities are the protocol's Capabilities, as the SDK declares them", () => {
  const validate = validator("Capabilities");
  for (const world of [fullWorld, {}, { capabilities: { hookRetention: { active: true }, lockTicks: true } }]) {
    const got = capabilities(world);
    assert.ok(validate(got), JSON.stringify(validate.errors));
  }
  // A World that declares every capability fills every field.
  assert.deepEqual(Object.keys(capabilities(fullWorld)).sort(), Object.keys(schema.$defs.Capabilities.properties).sort());
  assert.deepEqual(capabilities(fullWorld).hookRetention, { active: true });
  assert.deepEqual(capabilities(fullWorld).atomicStartHook, { active: false });
  assert.equal(capabilities(fullWorld).deploymentAffinity, true);
  // Each is a capability of the SDK, in its name and shape.
  const sdk = parseWorldCapabilities(capabilities(fullWorld));
  assert.deepEqual(Object.keys(sdk).sort(), Object.keys(capabilities(fullWorld)).sort());
  // Undeclared, each is off.
  const none = capabilities({});
  assert.equal(none.hookRetention, undefined);
  assert.ok(Object.values(none).every((value) => value === false));
});

test("features are the protocol's Features, from the World's members", () => {
  const validate = validator("Features");
  for (const world of [fullWorld, {}, { events: { createBatch() {} } }]) {
    assert.ok(validate(features(world)), JSON.stringify(validate.errors));
  }
  const full = features(fullWorld);
  assert.deepEqual(Object.keys(full).sort(), Object.keys(schema.$defs.Features.properties).sort());
  for (const [key, value] of Object.entries(full)) {
    if (key !== "maxQueueDelayMs") assert.equal(value, true, key);
  }
  assert.equal(full.maxQueueDelayMs, 23 * 60 * 60 * 1000);
  assert.equal(features({}).createBatch, false);
  assert.equal(features({ events: { createBatch() {} } }).createBatch, true);
});

test("the core takes a delivery start with a World's capabilities and features", async () => {
  const instance = await Instance.create();
  const [session] = instance.start(
    encode({ ...firstVector.start, capabilities: capabilities(fullWorld), features: features(fullWorld) }),
  );
  session.free();
});

test("a queue message converts to the variant its fields tell", () => {
  assert.deepEqual(toProtocol({ __healthCheck: true, correlationId: "c" }, "QueuePayload"), {
    __healthCheck: true,
    correlationId: "c",
  });
  assert.deepEqual(toProtocol({ __lockTick: true, id: "lock:1", deploymentId: "dpl_1" }, "QueuePayload"), {
    __lockTick: true,
    id: "lock:1",
    deploymentId: "dpl_1",
  });
  // The SDK stamps a `requestedAt` the protocol has no field for.
  const step = toProtocol({ ...stepMessage, requestedAt: new Date() }, "QueuePayload");
  assert.deepEqual(step, stepMessage);
  // The World's Dates read as milliseconds.
  const startHook = { token: "t", hookId: "hook_1", tokenRetentionUntil: new Date(createdAt) };
  const runInput = { input: new Uint8Array([1]), deploymentId: "dpl_1", workflowName: "order", specVersion: 9, startHook };
  assert.equal(toProtocol({ runId, runInput }, "QueuePayload").runInput.startHook.tokenRetentionUntil, createdAt);
});

test("an untagged result converts to the variant its fields tell", () => {
  const err = { code: "internal", message: "down" };
  assert.deepEqual(toProtocol({ err }, "Result_QueueResult_or_WorldError"), { err });
  assert.deepEqual(toProtocol({ ok: { messageId: "m" } }, "Result_QueueResult_or_WorldError"), { ok: { messageId: "m" } });
  assert.deepEqual(toProtocol({ queued: {} }, "WorldResult"), { queued: {} });
  assert.deepEqual(toProtocol({ encryptionKey: null }, "WorldResult"), { encryptionKey: null });
  assert.throws(() => toProtocol({ id: "x" }, "QueuePayload"), /QueuePayload: no variant fits/);
});

test("a queue message's times are in the World's form as the SDK types them", () => {
  const world = toWorld(stepMessage, "QueuePayload");
  // The SDK keeps these as numbers.
  assert.equal(world.stepCreatedAt, createdAt);
  assert.equal(world.runContext.startedAt, createdAt);
  assert.equal(world.waitContinuation.resumeAtMs, createdAt);
  assert.equal(world.waitContinuation.hopAtMs, createdAt);
  assert.ok(WorkflowInvokePayloadSchema.safeParse(world).success);
  assert.ok(QueuePayloadSchema.safeParse(world).success);
  // And a start hook's retention as a Date.
  const startHook = { token: "t", hookId: "hook_1", tokenRetentionUntil: createdAt };
  const runInput = { input: new Uint8Array([1]), deploymentId: "dpl_1", workflowName: "order", specVersion: 9, startHook };
  const first = toWorld({ runId, runInput }, "QueuePayload");
  assert.deepEqual(first.runInput.startHook.tokenRetentionUntil, new Date(createdAt));
  assert.ok(QueuePayloadSchema.safeParse(first).success);
});

test("an event's own times and its data's convert to Dates", () => {
  const event = toWorld(
    { runId, eventId: "evnt_1", createdAt, occurredAt: createdAt + 1, specVersion: 9, eventType: "wait_created", data: { resumeAt: createdAt + 2 } },
    "Event",
  );
  assert.deepEqual(event.createdAt, new Date(createdAt));
  assert.deepEqual(event.occurredAt, new Date(createdAt + 1));
  assert.deepEqual(event.data.resumeAt, new Date(createdAt + 2));
});

test("queue.queue queues the message in the World's form", async () => {
  const sent = [];
  const world = {
    async queue(queueName, message, opts) {
      sent.push({ queueName, message, opts });
      return { messageId: "msg_1" };
    },
  };
  const input = { queueName: "__wkf_step_charge", message: { ...stepMessage, stepId: null }, opts: { idempotencyKey: "k", delaySeconds: null } };
  assert.deepEqual(await callWorld(world, { method: "queue.queue", input }), { ok: { queued: { messageId: "msg_1" } } });
  assert.equal(sent[0].queueName, "__wkf_step_charge");
  assert.deepEqual(sent[0].opts, { idempotencyKey: "k" });
  assert.equal("stepId" in sent[0].message, false);
  assert.ok(QueuePayloadSchema.safeParse(sent[0].message).success);
  const anonymous = { async queue() { return { messageId: null }; } };
  assert.deepEqual(await callWorld(anonymous, { method: "queue.queue", input }), { ok: { queued: {} } });
});

test("queue.queueBatch uses the World's queueBatch and reports each item", async () => {
  const batches = [];
  const world = {
    async queueBatch(queueName, items) {
      batches.push({ queueName, items });
      return [
        { messageId: "msg_1" },
        { messageId: null, error: "full", retryable: true },
        { messageId: null, error: "bad", retryable: false },
      ];
    },
  };
  const item = { message: stepMessage, opts: { idempotencyKey: "k" } };
  const input = { queueName: "__wkf_step_charge", items: [item, item, item] };
  assert.deepEqual(await callWorld(world, { method: "queue.queueBatch", input }), {
    ok: {
      queuedBatch: [
        { ok: { messageId: "msg_1" } },
        { err: { code: "internal", message: "full" } },
        { err: { code: "invalid_argument", message: "bad" } },
      ],
    },
  });
  assert.equal(batches[0].items.length, 3);
  assert.ok(QueuePayloadSchema.safeParse(batches[0].items[0].message).success);
  // A batch that leaves out a result fails as a whole.
  const short = { async queueBatch() { return [{ messageId: "msg_1" }]; } };
  assert.equal((await callWorld(short, { method: "queue.queueBatch", input })).err.code, "internal");
});

test("queue.queueBatch queues one message at a time on a World without queueBatch", async () => {
  let count = 0;
  const world = {
    async queue() {
      count++;
      if (count === 2) throw Object.assign(new Error("throttled"), { status: 429 });
      return { messageId: `msg_${count}` };
    },
  };
  const input = { queueName: "__wkf_workflow_order", items: [{ message: { runId } }, { message: { runId } }] };
  assert.deepEqual(await callWorld(world, { method: "queue.queueBatch", input }), {
    ok: { queuedBatch: [{ ok: { messageId: "msg_1" } }, { err: { code: "resource_exhausted", message: "throttled" } }] },
  });
});

test("events.createBatch writes through the World's createBatch", async () => {
  const calls = [];
  const stored = (eventId, eventType, data) => ({ runId, eventId, eventType, eventData: data, createdAt: new Date(createdAt), specVersion: 9 });
  const world = {
    events: {
      async createBatch(id, requests, params) {
        calls.push({ id, requests, params });
        return {
          results: [
            { status: 200, event: stored("evnt_1", "wait_completed", { resumeAt: new Date(createdAt) }) },
            { status: 409, error: "entity_conflict", message: "taken" },
          ],
          events: [stored("evnt_0", "run_started")],
          hasMore: true,
          allocated: 2,
        };
      },
    },
  };
  const event = { eventType: "wait_completed", correlationId: "wait_1", specVersion: 9, occurredAt: createdAt, consumedThrough: 3, data: { resumeAt: createdAt } };
  const input = { runId, inBand: true, expectedSeqInBand: 4, eventCount: 5, events: [event, { ...event, correlationId: "wait_2" }] };
  const answer = await callWorld(world, { method: "events.createBatch", input });
  const [{ requests, params }] = calls;
  assert.deepEqual(params, { inBand: true, expectedSeqInBand: 4, eventCount: 5 });
  assert.deepEqual(requests[0], {
    event: { eventType: "wait_completed", correlationId: "wait_1", specVersion: 9, eventData: { resumeAt: new Date(createdAt) } },
    occurredAt: new Date(createdAt),
    consumedThrough: 3,
  });
  const batch = answer.ok.eventBatch;
  assert.equal(batch.results[0].ok.event.createdAt, createdAt);
  assert.equal(batch.results[0].ok.event.data.resumeAt, createdAt);
  assert.deepEqual(batch.results[1].err, { code: "conflict", message: "taken", sentinel: "entity_conflict" });
  assert.equal(batch.events[0].eventId, "evnt_0");
  assert.equal(batch.hasMore, true);
  assert.equal(batch.allocated, 2);
  // Without createBatch the World declares no features.createBatch.
  const single = await callWorld({ events: {} }, { method: "events.createBatch", input });
  assert.equal(single.err.code, "unimplemented");
});

test("events.create passes the event's time and consumed slots as parameters", async () => {
  let call;
  const world = {
    events: {
      async create(id, event, params) {
        call = { id, event, params };
        return { event: { runId, eventId: "evnt_1", ...event, createdAt: new Date(createdAt) } };
      },
    },
  };
  const event = { eventType: "wait_completed", correlationId: "wait_1", specVersion: 9, occurredAt: createdAt, consumedThrough: 3, data: { resumeAt: createdAt } };
  const answer = await callWorld(world, { method: "events.create", input: { runId, event, options: { inBand: true, expectedSeqInBand: 4 } } });
  assert.equal(answer.ok.event.event.eventId, "evnt_1");
  assert.deepEqual(call.event, { eventType: "wait_completed", correlationId: "wait_1", specVersion: 9, eventData: { resumeAt: new Date(createdAt) } });
  assert.deepEqual(call.params, { skipPreload: true, inBand: true, expectedSeqInBand: 4, occurredAt: new Date(createdAt), consumedThrough: 3 });
});

test("runs.getEncryptionKey answers the World's key for the run's deployment", async () => {
  const key = new Uint8Array(32).fill(7);
  let asked;
  const world = {
    async getEncryptionKeyForRun(id, context) {
      asked = { id, context };
      return key;
    },
  };
  const input = { runId, deploymentId: "dpl_1" };
  assert.deepEqual(await callWorld(world, { method: "runs.getEncryptionKey", input }), { ok: { encryptionKey: key } });
  assert.deepEqual(asked, { id: runId, context: { deploymentId: "dpl_1" } });
  const unencrypted = { async getEncryptionKeyForRun() { return undefined; } };
  assert.deepEqual(await callWorld(unencrypted, { method: "runs.getEncryptionKey", input }), { ok: { encryptionKey: null } });
  assert.deepEqual(await callWorld({}, { method: "runs.getEncryptionKey", input }), { ok: { encryptionKey: null } });
});
