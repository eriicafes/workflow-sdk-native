// The package in Node: its module, codec and World adapter.
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { encode, Instance, PROTOCOL_VERSION } from "@workflow/native";
import { capabilitiesOf, environmentOf } from "@workflow/native/world";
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
  assert.equal(environmentOf({ getEnvironment: () => "preview" }), "preview");
  assert.equal(environmentOf({ getEnvironment: () => "" }), undefined);
  assert.equal(environmentOf({}), undefined);
});

test("the delivery vectors play through the package", async () => {
  const instance = await Instance.create();
  for (const vector of vectors) play(instance, vector);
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
