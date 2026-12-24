// The World adapter's conversions between the protocol's types and a
// Workflow SDK World's.
import assert from "node:assert/strict";
import { test } from "node:test";
import { toProtocol, toWorld } from "@workflow/native/world";
import { QueuePayloadSchema, WorkflowInvokePayloadSchema } from "@workflow/world";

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
