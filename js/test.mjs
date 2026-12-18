// Plays the delivery vectors in spec/vectors/delivery through the packaged
// module and codec: each step's request has the expected type, and each
// delivery ends with the expected outcome.
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { decode, encode, Instance, PROTOCOL_VERSION } from "./index.mjs";
import { capabilitiesOf, environmentOf } from "./world.mjs";

const dir = new URL("../spec/vectors/delivery/", import.meta.url);
const vectors = readdirSync(dir)
  .sort()
  .map((name) => JSON.parse(readFileSync(new URL(name, dir), "utf8")));

test("the packaged module speaks the package's protocol version", async () => {
  const instance = await Instance.create();
  assert.equal(instance.protocolVersion(), PROTOCOL_VERSION);
});

test("a World's environment is what its getEnvironment returns", () => {
  assert.equal(environmentOf({ getEnvironment: () => "preview" }), "preview");
  assert.equal(environmentOf({ getEnvironment: () => "" }), undefined);
  assert.equal(environmentOf({}), undefined);
});

test("the delivery vectors play through the package", async () => {
  const instance = await Instance.create();
  for (const vector of vectors) {
    const [session, first] = instance.start(encode(vector.start));
    let next = decode(first);
    try {
      for (const [index, step] of vector.script.entries()) {
        const at = `${vector.name}: step ${index}`;
        if (step.expect) {
          assert.equal(next.type, step.expect.type, at);
          if (next.type === "done") assert.deepEqual(next.outcome, step.expect.outcome, at);
        } else if (step.send) {
          next = decode(session.send(encode(step.send)));
        } else if (step.stepCommand) {
          assert.equal(decode(session.stepCommand(encode(step.stepCommand))).type, step.reply.type, at);
        } else {
          assert.equal(decode(session.command(encode(step.command))).type, step.reply.type, at);
        }
      }
    } finally {
      session.free();
    }
  }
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
  assert.deepEqual(capabilitiesOf(world), {
    inBandFence: true,
    batch: true,
    deploymentAffinity: false,
    hookRetention: true,
    hookForceClaim: false,
    lockTicks: true,
  });
  assert.deepEqual(capabilitiesOf({ events: {} }), {
    inBandFence: false,
    batch: false,
    deploymentAffinity: false,
    hookRetention: false,
    hookForceClaim: false,
    lockTicks: false,
  });
});
