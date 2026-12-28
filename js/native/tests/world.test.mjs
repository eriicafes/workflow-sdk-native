// The World adapter: its World calls against a Workflow SDK World, the
// description of a World it hands the core, and the core's messages in the
// World's own shapes. How the core reads the World's shapes is pinned by
// spec/vectors/wire-read.
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";
import { decode, encode, Host, Instance } from "@eriicafes/workflow-native";
import { loadModule } from "@eriicafes/workflow-native/module";
import { callWorld, describeWorld, limits, methods, optimizations, worldError } from "@eriicafes/workflow-native/world";
import { CreateEventSchema, QueuePayloadSchema } from "@workflow/world";

const vectorDir = new URL("../../../spec/vectors/delivery/", import.meta.url);
const vector = (name) => JSON.parse(readFileSync(new URL(`${name}.json`, vectorDir), "utf8"));
const firstVector = JSON.parse(readFileSync(new URL(readdirSync(vectorDir).sort()[0], vectorDir), "utf8"));

const runId = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
const createdAt = 1742984105076;

// A World with every capability the SDK declares and every optional member
// the core reads.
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
  analytics: { usage() {} },
  runs: { get() {}, experimentalSetAttributes() {}, deleteDataMany() {}, getMany() {}, cancelMany() {} },
  events: { create() {}, createBatch() {}, subscribe() {} },
  streams: { get() {} },
  regionForRunId() {},
  getManifest() {},
  getEnvironment: () => "production",
  specVersion: 11,
};

test("a World is described by its declared capabilities and its methods", () => {
  const description = describeWorld(fullWorld);
  assert.equal(description.capabilities, fullWorld.capabilities);
  assert.equal(description.environment, "production");
  assert.equal(description.specVersion, 11);
  // The SDK's Worlds declare no queue limit.
  assert.equal(description.maxQueueDelayMs, undefined);
  for (const name of ["events.createBatch", "runs.getMany", "streams.get", "analytics.usage", "regionForRunId", "getManifest"]) {
    assert.ok(description.methods.includes(name), name);
  }
  // A World's methods on its prototypes count.
  class Events {
    createBatch() {}
  }
  assert.deepEqual(methods({ events: new Events() }), ["events.createBatch"]);
  // And those of a namespace's namespaces, as the SDK's analytics has them.
  assert.deepEqual(methods({ analytics: { runs: { list() {} }, usage: { getRun() {} } } }), [
    "analytics.runs.list",
    "analytics.usage.getRun",
  ]);
  assert.deepEqual(describeWorld({}), { methods: [] });
});

test("the poll intervals are read from the environment in milliseconds", () => {
  assert.deepEqual(
    limits({ WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS: "0", WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS: "2500.5" }),
    { orchestratorPollInterval: 0, orchestratorFeedPollInterval: 2_500 },
  );
  assert.deepEqual(limits({ WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS: "-1", WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS: "soon" }), {});
});

test("the tuning limits are read from the environment as the SDK reads them", () => {
  assert.deepEqual(
    limits({
      WORKFLOW_MAX_INLINE_STEPS: "40",
      WORKFLOW_V2_TIMEOUT_MS: "90000",
      WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS: "1500",
      WORKFLOW_REPLAY_TIMEOUT_MS: "1000",
      WORKFLOW_MAX_EVENTS_OVERRIDE: "500",
      WORKFLOW_MAX_QUEUE_DELIVERIES: "0",
      WORKFLOW_DEPLOYMENT_MISMATCH_MAX_RETRIES: "0",
      WORKFLOW_ORCHESTRATOR_RATE_WAIT_MS: "0",
    }),
    {
      maxInlineSteps: 16,
      maxInlineStepsDuration: 90_000,
      inlineStepDeadlineMargin: 1_500,
      replayTimeout: 30_000,
      maxEvents: 500,
      maxDeliveries: 1,
      deploymentMismatchMaxRetries: 0,
      rateWait: 0,
    },
  );
  // Values the SDK ignores are left out.
  assert.deepEqual(
    limits({
      WORKFLOW_MAX_INLINE_STEPS: "-1",
      WORKFLOW_V2_TIMEOUT_MS: "0",
      WORKFLOW_REPLAY_TIMEOUT_MS: "soon",
      WORKFLOW_MAX_EVENTS_OVERRIDE: "0",
      WORKFLOW_MAX_QUEUE_DELIVERIES: "2.5",
    }),
    {},
  );
});

test("the optimizations are read from the environment as the SDK reads them", () => {
  assert.deepEqual(optimizations({}), {});
  assert.deepEqual(
    optimizations({ WORKFLOW_TURBO: "FALSE", WORKFLOW_OPTIMISTIC_INLINE_START: "0", WORKFLOW_OPTIMISTIC_BACKGROUND_START: "True", WORKFLOW_RETAINED_VM: "0" }),
    { turbo: false, optimisticInlineStart: false, optimisticBackgroundStart: true, retainedWorkflow: false },
  );
  // Values that keep the SDK's defaults are left out.
  assert.deepEqual(
    optimizations({ WORKFLOW_TURBO: "1", WORKFLOW_OPTIMISTIC_INLINE_START: "true", WORKFLOW_OPTIMISTIC_BACKGROUND_START: "0" }),
    {},
  );
});

test("the wait limits are read from the environment as the SDK reads them", () => {
  assert.deepEqual(limits({}), {});
  assert.deepEqual(
    limits({ WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS: "60", WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS: "7.5" }),
    { waitContinuationMaxDelay: 60_000, nearElapsedWaitThreshold: 7_500 },
  );
  // Below the minimum is clamped; not a number, or not an integer, is ignored.
  assert.deepEqual(
    limits({ WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS: "0", WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS: "-3" }),
    { waitContinuationMaxDelay: 1_000, nearElapsedWaitThreshold: 0 },
  );
  assert.deepEqual(
    limits({ WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS: "1.5", WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS: "soon" }),
    {},
  );
});

test("an invalid tuning value warns as the SDK's envNumber does, once per process", () => {
  const logged = [];
  const warn = console.warn;
  console.warn = (...line) => logged.push(line);
  try {
    const env = {
      WORKFLOW_RUN_AHEAD_DEPTH: "deep",
      WORKFLOW_MAX_QUEUE_DELIVERIES: "99",
      WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS: "-4",
      WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD: "-1",
    };
    assert.deepEqual(limits(env), { maxDeliveries: 48, waitContinuationMaxDelay: 1_000 });
    limits(env);
  } finally {
    console.warn = warn;
  }
  assert.deepEqual(logged, [
    ["[workflow] WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS below minimum 1; clamped"],
    ["[workflow] WORKFLOW_MAX_QUEUE_DELIVERIES above maximum 48; clamped"],
    ["[workflow-sdk] Ignoring WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD: not a nonnegative integer; using default", { raw: "-1", defaultValue: 100 }],
    ["[workflow] Ignoring WORKFLOW_RUN_AHEAD_DEPTH: not a finite integer; using default 10"],
  ]);
});

test("the core takes a host with a World's description as it is", async () => {
  const instance = await Instance.create(await loadModule());
  const [session] = instance.start(new Host({ ...firstVector.host, ...describeWorld(fullWorld) }), encode(firstVector.start));
  session.free();
});

// Plays a vector up to the first World call of `method`, and returns its
// input as the core wrote it.
async function firstCall(name, method) {
  const instance = await Instance.create(await loadModule());
  const { host, start, script } = vector(name);
  const [session, first] = instance.start(new Host(host), encode(start));
  try {
    let turn = decode(first);
    for (const step of script) {
      const call = turn.actions.find((action) => action.type === "worldCall" && action.call.method === method);
      if (call) return call.call.input;
      if (step.feed) turn = decode(session.feed(encode(step.feed)));
      else if (step.command) session.command(encode(step.command));
    }
  } finally {
    session.free();
  }
  throw new Error(`${name} makes no ${method} call`);
}

test("the core's queue messages are the SDK's, with Dates where it keeps Dates", async () => {
  const input = await firstCall("orchestrator-first-step", "queue.queueBatch");
  const { message } = input.items.find((item) => item.message.stepId);
  assert.ok(QueuePayloadSchema.safeParse(message).success, JSON.stringify(QueuePayloadSchema.safeParse(message).error));
  // The SDK keeps these as numbers.
  assert.equal(typeof message.stepCreatedAt, "number");
});

test("the core's new events are the SDK's, with Dates for its times", async () => {
  // A lone wait_created goes out as an events.create.
  const input = await firstCall("orchestrator-wait-hops", "events.create");
  const event = input.event;
  assert.equal(event.eventType, "wait_created");
  assert.ok(event.data.resumeAt instanceof Date);
  const { data, occurredAt, consumedThrough, ...rest } = event;
  const parsed = CreateEventSchema.safeParse({ ...rest, eventData: data });
  assert.ok(parsed.success, JSON.stringify(parsed.error));
});

test("queue.queue queues the message as the core wrote it", async () => {
  const sent = [];
  const world = {
    async queue(queueName, message, opts) {
      sent.push({ queueName, message, opts });
      return { messageId: "msg_1" };
    },
  };
  const input = { queueName: "__wkf_workflow_order", message: { runId }, opts: { idempotencyKey: "k" } };
  assert.deepEqual(await callWorld(world, { method: "queue.queue", input }), { ok: { queued: { messageId: "msg_1" } } });
  assert.deepEqual(sent, [{ queueName: "__wkf_workflow_order", message: { runId }, opts: { idempotencyKey: "k" } }]);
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
  const item = { message: { runId }, opts: { idempotencyKey: "k" } };
  const input = { queueName: "__wkf_workflow_order", items: [item, item, item] };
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
    ok: { queuedBatch: [{ ok: { messageId: "msg_1" } }, { err: { code: "resource_exhausted", message: "throttled", status: 429 } }] },
  });
});

test("events.createBatch writes through the World's createBatch and answers its result as it is", async () => {
  const calls = [];
  const stored = (eventId, eventType, data) => ({ runId, eventId, eventType, eventData: data, createdAt: new Date(createdAt), specVersion: 9 });
  const results = [
    { status: 200, event: stored("evnt_1", "wait_completed", { resumeAt: new Date(createdAt) }) },
    { status: 409, error: "entity_conflict", message: "taken" },
  ];
  const world = {
    events: {
      async createBatch(id, requests, params) {
        calls.push({ id, requests, params });
        return { results, events: [stored("evnt_0", "run_started")], hasMore: true, allocated: 2 };
      },
    },
  };
  const event = { eventType: "wait_completed", correlationId: "wait_1", specVersion: 9, occurredAt: new Date(createdAt), consumedThrough: 3, data: { resumeAt: new Date(createdAt) } };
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
  assert.equal(batch.results[0].ok, results[0]);
  assert.deepEqual(batch.results[1].err, { code: "conflict", message: "taken", sentinel: "entity_conflict", status: 409 });
  assert.equal(batch.events[0].eventId, "evnt_0");
  assert.equal(batch.hasMore, true);
  assert.equal(batch.allocated, 2);
  // A World without createBatch has no events.createBatch method.
  const single = await callWorld({ events: {} }, { method: "events.createBatch", input });
  assert.equal(single.err.code, "unimplemented");
});

test("events.create passes the event's time, consumed slots and options as parameters", async () => {
  let call;
  const result = { event: { runId, eventId: "evnt_1", eventType: "wait_completed", createdAt: new Date(createdAt) } };
  const world = {
    events: {
      async create(id, event, params) {
        call = { id, event, params };
        return result;
      },
    },
  };
  const event = { eventType: "wait_completed", correlationId: "wait_1", specVersion: 9, occurredAt: new Date(createdAt), consumedThrough: 3, data: { resumeAt: new Date(createdAt) } };
  const answer = await callWorld(world, { method: "events.create", input: { runId, event, options: { inBand: true, expectedSeqInBand: 4 } } });
  assert.equal(answer.ok.event, result);
  assert.deepEqual(call.event, { eventType: "wait_completed", correlationId: "wait_1", specVersion: 9, eventData: { resumeAt: new Date(createdAt) } });
  assert.deepEqual(call.params, { inBand: true, expectedSeqInBand: 4, occurredAt: new Date(createdAt), consumedThrough: 3 });
});

test("events.create answers an event the World names nothing of as the one sent", async () => {
  const world = { events: { async create() { return { event: {} }; } } };
  const event = { eventType: "wait_completed", correlationId: "wait_1", specVersion: 9, data: { resumeAt: new Date(createdAt) } };
  const { event: answered } = (await callWorld(world, { method: "events.create", input: { runId, event, options: {} } })).ok.event;
  assert.equal(answered.eventId, "");
  assert.equal(answered.runId, runId);
  assert.equal(answered.eventType, "wait_completed");
  assert.equal(answered.correlationId, "wait_1");
});

test("events.create answers without the payloads the World answered as references", async () => {
  const bytes = new Uint8Array([1, 2]);
  const world = {
    events: {
      async create() {
        return { event: { runId, eventId: "evnt_1", eventType: "step_completed", createdAt: new Date(createdAt), eventData: { stepName: "add", result: { lazyRef: "evnt_1:result" }, error: bytes } } };
      },
    },
  };
  const event = { eventType: "step_completed", correlationId: "step_1", specVersion: 9, data: { stepName: "add", result: bytes } };
  const answer = await callWorld(world, { method: "events.create", input: { runId, event, options: {} } });
  assert.deepEqual(answer.ok.event.event.eventData, { stepName: "add", error: bytes });
});

test("runs.get answers a run the World doesn't return as not found", async () => {
  const world = { runs: { async get() { return undefined; } } };
  const answer = await callWorld(world, { method: "runs.get", input: { runId } });
  assert.deepEqual(answer.err, { code: "not_found", message: `Workflow run "${runId}" not found`, sentinel: "run_not_found", name: "WorkflowRunNotFoundError" });
});

test("a run_started of a running run passes to the core as the World answers it", async () => {
  const run = { runId, status: "running", specVersion: 9, workflowName: "order", createdAt: new Date(createdAt), updatedAt: new Date(createdAt) };
  const world = { events: { async create() { return { run, maxEvents: 25000 }; } } };
  const event = { eventType: "run_started", specVersion: 9 };
  assert.deepEqual(await callWorld(world, { method: "events.create", input: { runId, event } }), { ok: { event: { run, maxEvents: 25000 } } });
  // A run stored without a spec version is on record with none, which hands
  // its messages to no other orchestrator, as the SDK reads it.
  const { specVersion, ...legacy } = run;
  const unversioned = { events: { async create() { return { run: legacy }; } } };
  assert.deepEqual(await callWorld(unversioned, { method: "events.create", input: { runId, event } }), { ok: { event: { run: { ...legacy, specVersion: 0 } } } });
  // A World that refuses it with the SDK's code names it.
  const refusing = {
    events: {
      async create() {
        throw Object.assign(new Error("already started"), { name: "EntityConflictError", code: "run-already-started" });
      },
    },
  };
  const { err } = await callWorld(refusing, { method: "events.create", input: { runId, event } });
  assert.equal(err.sentinel, "run_already_started");
});

test("a force-claimed hook's refusal names the token and the run and hook that took it", async () => {
  const thrown = Object.assign(new Error("taken"), {
    name: "HookForceClaimedError",
    token: "tok_1",
    claimedByRunId: "wrun_b",
    claimedByHookId: "hook_b",
  });
  assert.deepEqual(worldError(thrown), {
    code: "conflict",
    message: "taken",
    sentinel: "hook_force_claimed",
    name: "HookForceClaimedError",
    conflictingRunId: "wrun_b",
    claimedByHookId: "hook_b",
    token: "tok_1",
  });
});

test("runs.get reads the run with the payloads the core asks for", async () => {
  const asked = [];
  const world = {
    runs: {
      async get(id, params) {
        asked.push(params.resolveData);
        return { runId: id };
      },
    },
  };
  await callWorld(world, { method: "runs.get", input: { runId, resolveData: "none" } });
  await callWorld(world, { method: "runs.get", input: { runId } });
  assert.deepEqual(asked, ["none", "all"]);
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

test("a World's unbounded event ceiling answers as the protocol's", async () => {
  const unbounded = Number.MAX_SAFE_INTEGER;
  const world = {
    events: {
      async list() {
        return { data: [], cursor: null, hasMore: false, maxEvents: unbounded };
      },
      async create() {
        return { event: { runId, eventId: "evnt_1" }, maxEvents: 25_000 };
      },
      async createBatch() {
        return { results: [{ status: 200, event: { runId, eventId: "evnt_1" }, maxEvents: unbounded }] };
      },
    },
  };
  const list = await callWorld(world, { method: "events.list", input: { runId } });
  assert.equal(list.ok.events.maxEvents, 0xffffffff);
  const create = await callWorld(world, { method: "events.create", input: { runId, event: { eventType: "run_started" } } });
  assert.equal(create.ok.event.maxEvents, 25_000);
  const batch = await callWorld(world, { method: "events.createBatch", input: { runId, events: [{ eventType: "run_started" }] } });
  assert.equal(batch.ok.eventBatch.results[0].ok.maxEvents, 0xffffffff);
});
