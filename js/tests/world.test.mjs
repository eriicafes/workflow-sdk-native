// The World adapter: the capabilities and features it reads from a
// Workflow SDK World, and its conversions.
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { encode, Instance } from "@workflow/native";
import { capabilities, features, toProtocol, toWorld } from "@workflow/native/world";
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
