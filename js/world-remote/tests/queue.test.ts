import { type Attributes, metrics } from "@opentelemetry/api";
import { expect, onTestFinished, test } from "vitest";
import { fakeWorld } from "./helpers.js";

test("queues health checks with the SDK message for the app to answer", async () => {
	const { world, calls } = await fakeWorld(() => ({ messageId: "msg_probe" }));
	await expect(world.queue("__wkf_workflow_report" as never, { __healthCheck: true, correlationId: "probe_01" })).resolves.toEqual({ messageId: "msg_probe" });
	const queued = calls.find((call) => call.method === "queue.queue")?.input;
	expect(queued?.runId).toBeUndefined();
	expect(JSON.parse(new TextDecoder().decode(queued?.sdkMessage as Uint8Array))).toEqual({ queueName: "__wkf_workflow_report", message: { __healthCheck: true, correlationId: "probe_01" } });
});

test("reports each message of a batch and forwards a step's telemetry", async () => {
	const { world, calls } = await fakeWorld(({ method }) => {
		if (method === "queue.queueBatch") {
			return [{ messageId: "msg_01" }, { messageId: "", error: "busy", retryable: true }, { messageId: "", error: "refused" }, { messageId: "" }];
		}
		return { event: { runId: "wrun_01", eventId: "evnt_02", eventType: "wait_created", correlationId: "step_01", data: null }, allocated: 1 };
	});
	const createdAt = 1_700_000_000_123;
	const step = (stepId: string, fields: Record<string, unknown> = {}) => ({ message: { runId: "wrun_01", stepId, stepName: "step//example.com/app//send", ...fields } as never, opts: { idempotencyKey: stepId } });
	const results = await world.queueBatch("__wkf_workflow_workflow//example.com/app//Report" as never, [step("step_01", { stepCreatedAt: createdAt }), step("step_02"), step("step_03"), step("step_04")]);
	// A refused message is reported in its place, with whether sending the
	// batch again may store it, and a message stored without an ID has none.
	expect(results).toEqual([{ messageId: "msg_01" }, { messageId: null, error: "busy", retryable: true }, { messageId: null, error: "refused", retryable: false }, { messageId: null }]);
	const items = calls.find((call) => call.method === "queue.queueBatch")?.input.items as Record<string, unknown>[];
	// Dates travel as exact RFC 3339 text.
	expect(items[0]?.stepCreatedAt).toBe(new Date(createdAt).toISOString());
	expect(items[1]).not.toHaveProperty("stepCreatedAt");

	// A step's creation time and the mark of a failure recorded after its
	// function ran reach the World with the write.
	await world.events.create("wrun_01", { eventType: "step_started", correlationId: "step_01", eventData: { stepName: "send", attempt: 1 } } as never, { stepCreatedAt: createdAt });
	await world.events.create("wrun_01", { eventType: "step_failed", correlationId: "step_01", eventData: { stepName: "send", attempt: 1, error: new Uint8Array([1]) } } as never, { afterStepBody: true });
	const writes = calls.filter((call) => call.method === "events.create").map((call) => call.input.options);
	expect(writes).toEqual([{ stepCreatedAt: new Date(createdAt).toISOString() }, { afterStepBody: true }]);
});

test("forwards reserved attributes, the queue's workflow and the waits to complete", async () => {
	const { world, calls } = await fakeWorld(
		({ method }) => {
			if (method === "events.createRun") {
				return { event: { runId: "wrun_01", eventId: "evnt_01", eventType: "run_created", data: null }, allocated: 1 };
			}
			return { runId: "wrun_01", attributes: {} };
		},
		{ features: { setAttributes: true } },
	);
	await world.events.create("wrun_01", {
		eventType: "run_created",
		eventData: { workflowName: "wf", input: new Uint8Array(), attributes: { $retention: "0" }, allowReservedAttributes: true },
	} as never);
	await world.runs.experimentalSetAttributes?.("wrun_01", [{ key: "$parentRunId", value: "wrun_00" }] as never, { allowReservedAttributes: true });
	await world.queue("__wkf_workflow_workflow//example.com/app//Report" as never, { runId: "wrun_01", runSpecVersion: 9, completeWaits: ["wait_01"] } as never);
	await world.queue("orders" as never, { runId: "wrun_01" } as never);

	expect(calls[0]?.input).toMatchObject({ allowReservedAttributes: true, attributes: { $retention: "0" } });
	expect(calls.find((call) => call.method === "runs.setAttributes")?.input).toMatchObject({ allowReservedAttributes: true });
	const queued = calls.filter((call) => call.method === "queue.queue").map((call) => call.input);
	// The SDK's queue name is the workflow's, which the World routes by.
	expect(queued[0]).toMatchObject({ workflowName: "workflow//example.com/app//Report", completeWaits: ["wait_01"], runSpecVersion: 9 });
	expect(queued[0]).not.toHaveProperty("queueName");
	expect(queued[1]).toMatchObject({ queueName: "orders" });
});

test("forwards a run's creation on its first message, keyed by the run, at the World's spec version", async () => {
	const { world, calls } = await fakeWorld(
		({ method }) => {
			if (method === "queue.queueBatch") return [{ messageId: "msg_01" }, { messageId: "msg_02" }];
			if (method === "queue.queue") return { messageId: "msg_01" };
			return { event: { runId: "wrun_01", eventId: "evnt_01", eventType: "run_created", data: null }, allocated: 1 };
		},
		{ specVersion: 10 },
	);
	expect(world.specVersion).toBe(10);
	const creation = {
		deploymentId: "dpl_1",
		workflowName: "workflow//example.com/app//Report",
		input: new Uint8Array([1]),
		executionContext: { workflowCoreVersion: "5.7.1" },
		attributes: { $rootRunId: "wrun_00" },
		allowReservedAttributes: true,
		startHook: { token: "tok" },
	};
	await world.events.create("wrun_01", { eventType: "run_created", specVersion: 9, eventData: creation } as never);
	await world.queue(
		"__wkf_workflow_workflow//example.com/app//Report" as never,
		{ runId: "wrun_01", traceCarrier: {}, runInput: { ...creation, specVersion: 8, environment: "production" } } as never,
		{ deploymentId: "dpl_1", specVersion: 8, retentionSeconds: 60 },
	);
	const created = calls.find((call) => call.method === "events.createRun")?.input;
	const queued = calls.find((call) => call.method === "queue.queue")?.input;
	// The message's delivery creates the run run_created describes.
	expect(queued?.runInput).toEqual(created);
	expect(queued?.runInput).toMatchObject({ runId: "wrun_01", workflowName: "workflow//example.com/app//Report", allowReservedAttributes: true, startHook: { token: "tok" } });
	// The World records the run at its own spec version, whatever was asked.
	expect(queued).toMatchObject({ workflowName: "workflow//example.com/app//Report", idempotencyKey: "wrun_01", runSpecVersion: 10, deploymentId: "dpl_1", retention: 60_000_000_000n });

	// A wake falls back to the options' spec version, and a step queue's
	// name is the SDK's, not a queue of the World.
	await world.queue("__wkf_step_step//example.com/app//send" as never, { runId: "wrun_01", stepId: "step_01" } as never, { specVersion: 9 });
	const step = calls.filter((call) => call.method === "queue.queue")[1]?.input;
	expect(step).toMatchObject({ runId: "wrun_01", stepId: "step_01", runSpecVersion: 9 });
	expect(step).not.toHaveProperty("queueName");
	expect(step).not.toHaveProperty("idempotencyKey");

	const results = await world.queueBatch("__wkf_workflow_workflow//example.com/app//Report" as never, [
		{ message: { runId: "wrun_01", runSpecVersion: 9 } as never },
		{ message: { runId: "wrun_02", runSpecVersion: 9 } as never, opts: { idempotencyKey: "key" } },
	]);
	expect(results).toEqual([{ messageId: "msg_01" }, { messageId: "msg_02" }]);
	expect(calls.find((call) => call.method === "queue.queueBatch")?.input).toEqual({
		items: [
			{ workflowName: "workflow//example.com/app//Report", runId: "wrun_01", runSpecVersion: 9, sdkMessage: expect.any(Uint8Array) },
			{ workflowName: "workflow//example.com/app//Report", runId: "wrun_02", runSpecVersion: 9, idempotencyKey: "key", sdkMessage: expect.any(Uint8Array) },
		],
	});
	// Each item carries the SDK's queue name and message, unchanged, with
	// bytes as the SDK's local queue writes them.
	await world.queue("__wkf_workflow_x" as never, { runId: "wrun_03", input: new Uint8Array([1, 2, 3]) } as never);
	const typed = calls.filter((call) => call.method === "queue.queue").at(-1)?.input;
	expect(JSON.parse(new TextDecoder().decode(typed?.sdkMessage as Uint8Array))).toEqual({ queueName: "__wkf_workflow_x", message: { runId: "wrun_03", input: { __type: "Uint8Array", data: "AQID" } } });
});

test("declares that its queue handler authenticates deliveries", async () => {
	const { world } = await fakeWorld(() => undefined);
	expect(world.queueAuthMode).toBe("skip");
});

test("hands a delivery to the handler and answers as the World reads it", async () => {
	const { world } = await fakeWorld(() => undefined, {}, { token: "secret" });
	const received: { message: unknown; meta: Record<string, unknown> }[] = [];
	let answer: () => unknown = () => undefined;
	const route = world.createQueueHandler("__wkf_workflow_", async (message, meta) => {
		received.push({ message, meta: meta as Record<string, unknown> });
		return answer() as never;
	});
	const delivery = () =>
		new Request("http://app/.well-known/workflow/v1/flow", {
			method: "POST",
			headers: {
				Authorization: "Bearer secret",
				"x-vqs-queue-name": "__wkf_workflow_a",
				"x-vqs-message-id": "msg_1",
				"x-vqs-message-attempt": "2",
				"x-vqs-message-delivery-count": "3",
				"x-vqs-message-created-at": "2026-01-02T03:04:05Z",
			},
			body: JSON.stringify({ runId: "wrun_1", input: { __type: "Uint8Array", data: "AQID" } }),
		});

	const done = await route(delivery());
	expect(await done.json()).toEqual({ ok: true });
	expect(received[0]?.message).toEqual({ runId: "wrun_1", input: new Uint8Array([1, 2, 3]) });
	expect(received[0]?.meta).toEqual({ queueName: "__wkf_workflow_a", messageId: "msg_1", attempt: 2, deliveryCount: 3, createdAt: new Date("2026-01-02T03:04:05Z") });

	answer = () => ({ timeoutSeconds: Infinity });
	expect(await (await route(delivery())).json()).toEqual({ timeoutSeconds: 1e9 });
	answer = () => {
		throw new Error("not yet");
	};
	expect((await route(delivery())).status).toBe(500);
});

test("refuses a delivery without the World's token or for another prefix", async () => {
	const refused: Attributes[] = [];
	metrics.setGlobalMeterProvider({
		getMeter: () => ({ createCounter: (name: string) => ({ add: (_: number, attributes: Attributes) => name === "workflow.queue.delivery.refused" && refused.push(attributes) }) }) as never,
	});
	onTestFinished(() => metrics.disable());
	const { world } = await fakeWorld(() => undefined, {}, { token: "secret" });
	const route = world.createQueueHandler("__wkf_workflow_", async () => undefined);
	const delivery = (headers: Record<string, string>) =>
		new Request("http://app/.well-known/workflow/v1/flow", {
			method: "POST",
			headers: { "Content-Type": "application/json", "x-vqs-queue-name": "__wkf_workflow_x", "x-vqs-message-id": "msg_x", "x-vqs-message-attempt": "1", ...headers },
			body: JSON.stringify({ runId: "wrun_x" }),
		});
	expect((await route(delivery({}))).status).toBe(401);
	expect((await route(delivery({ Authorization: "Bearer wrong-token-xx" }))).status).toBe(401);
	for (let attempt = 0; refused.length < 2 && attempt < 100; attempt++) {
		await new Promise((resolve) => setTimeout(resolve, 10));
	}
	expect(refused).toEqual([
		expect.objectContaining({ "http.route": "/.well-known/workflow/v1/flow", "workflow.queue.refusal_reason": "no-key" }),
		expect.objectContaining({ "http.route": "/.well-known/workflow/v1/flow", "workflow.queue.refusal_reason": "wrong-key" }),
	]);
	const other = await world.createQueueHandler("__other_", async () => undefined)(delivery({ Authorization: "Bearer secret" }));
	expect(other.status).toBe(400);
});

test("authorizeDelivery decides in place of the token", async () => {
	const { world } = await fakeWorld(() => undefined, {}, { token: "secret", authorizeDelivery: async (request) => request.headers.get("x-signature") === "ok" });
	const route = world.createQueueHandler("__wkf_workflow_", async () => undefined);
	const delivery = (headers: Record<string, string>) =>
		new Request("http://app/.well-known/workflow/v1/flow", {
			method: "POST",
			headers: { "Content-Type": "application/json", "x-vqs-queue-name": "__wkf_workflow_x", "x-vqs-message-id": "msg_x", "x-vqs-message-attempt": "1", ...headers },
			body: JSON.stringify({ runId: "wrun_x" }),
		});
	expect((await route(delivery({ Authorization: "Bearer secret" }))).status).toBe(401);
	expect((await route(delivery({ "x-signature": "ok" }))).status).toBe(200);
});
