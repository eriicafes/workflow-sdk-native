// The package in Node: its module, codec and World adapter.
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { decode, encode, Instance, PROTOCOL_VERSION } from "@workflow/native";
import { capabilities, environment } from "@workflow/native/world";
import { play } from "./play.mjs";

const dir = new URL("../../spec/vectors/delivery/", import.meta.url);
const vectors = readdirSync(dir)
  .sort()
  .map((name) => JSON.parse(readFileSync(new URL(name, dir), "utf8")));

test("the packaged module speaks the package's protocol version", async () => {
  const instance = await Instance.create();
  assert.equal(instance.protocolVersion(), PROTOCOL_VERSION);
});

test("a World's environment is what its getEnvironment returns", () => {
  assert.equal(environment({ getEnvironment: () => "preview" }), "preview");
  assert.equal(environment({ getEnvironment: () => "" }), undefined);
  assert.equal(environment({}), undefined);
});

test("the delivery vectors play through the package", async () => {
  const instance = await Instance.create();
  for (const vector of vectors) play(instance, vector);
});

test("a run_created is decided through a rules session", async () => {
  const instance = await Instance.create();
  const runId = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
  const event = {
    eventType: "run_created",
    specVersion: 9,
    data: { deploymentId: "dpl_1", workflowName: "order", input: new TextEncoder().encode("devl[1]") },
  };
  const [session, first] = instance.startRules(
    encode({
      call: { method: "events.create", input: { runId, event } },
      now: 1742984105076,
      limits: { maxEvents: 25000, hookRetentionDays: 30 },
    }),
  );
  let next = decode(first);
  while (next.type === "read") {
    next = decode(session.send(encode({ answers: next.reads.map(() => ({ type: "none" })) })));
  }
  session.free();
  assert.equal(next.decision.events[0].eventId, "evnt_00000000000000000000000001");
  assert.equal(next.decision.writes[0].type, "putRun");
  assert.equal(next.decision.writes[0].record.run.status, "pending");
});

test("fields left undefined are left out", async () => {
  const instance = await Instance.create();
  const start = { ...vectors[0].start, limits: undefined, deploymentId: undefined, capabilities: { lockTicks: undefined } };
  const [session] = instance.start(encode(start));
  session.free();
});

test("a World's capabilities are read as the SDK reads them", () => {
  const world = {
    capabilities: { inBandFence: true, hookRetention: { active: true }, lockTicks: true, rateLimits: true },
    events: { createBatch() {} },
  };
  assert.deepEqual(capabilities(world), {
    inBandFence: true,
    batch: true,
    deploymentAffinity: false,
    hookRetention: true,
    hookForceClaim: false,
    lockTicks: true,
  });
  assert.deepEqual(capabilities({ events: {} }), {
    inBandFence: false,
    batch: false,
    deploymentAffinity: false,
    hookRetention: false,
    hookForceClaim: false,
    lockTicks: false,
  });
});
