import { type Attributes, metrics } from "@opentelemetry/api";
import { expect, onTestFinished, test } from "vitest";
import { eventData, fakeWorld } from "./helpers.js";

test("queues health checks for the app to answer", async () => {
	const { world, calls } = await fakeWorld(() => ({ messageId: "msg_probe" }));
	await expect(world.queue("__wkf_workflow_report" as never, { __healthCheck: true, correlationId: "probe_01" })).resolves.toEqual({ messageId: "msg_probe" });
	expect(calls.find((call) => call.method === "queue.queue")?.input).toEqual({ queueName: "__wkf_workflow_report", message: { __healthCheck: true, correlationId: "probe_01" } });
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
	const items = calls.find((call) => call.method === "queue.queueBatch")?.input.items as { message: Record<string, unknown> }[];
	expect(Number(items[0]?.message.stepCreatedAt)).toBe(createdAt);
	expect(items[1]?.message).not.toHaveProperty("stepCreatedAt");

	// A step's creation time and the mark of a failure recorded after its
	// function ran reach the World with the write.
	await world.events.create("wrun_01", { eventType: "step_started", correlationId: "step_01", eventData: { stepName: "send", attempt: 1 } } as never, { stepCreatedAt: createdAt });
	await world.events.create("wrun_01", { eventType: "step_failed", correlationId: "step_01", eventData: { stepName: "send", attempt: 1, error: new Uint8Array([1]) } } as never, { afterStepBody: true });
	const writes = calls.filter((call) => call.method === "events.create").map((call) => call.input.options);
	expect(writes).toEqual([{ stepCreatedAt: new Date(createdAt).toISOString() }, { afterStepBody: true }]);
});

test("forwards reserved attributes", async () => {
	const { world, calls } = await fakeWorld(
		({ method }) => {
			if (method === "events.create") {
				return { event: { runId: "wrun_01", eventId: "evnt_01", eventType: "run_created", data: null }, allocated: 1 };
			}
			return { attributes: { $parentRunId: "wrun_00" } };
		},
		{ features: { setAttributes: true } },
	);
	await world.events.create("wrun_01", {
		eventType: "run_created",
		eventData: { workflowName: "wf", input: new Uint8Array(), attributes: { $retention: "0" }, allowReservedAttributes: true },
	} as never);
	const set = await world.runs.experimentalSetAttributes?.("wrun_01", [{ key: "$parentRunId", value: "wrun_00" }] as never, { allowReservedAttributes: true });

	expect(eventData(calls[0])).toMatchObject({ allowReservedAttributes: true, attributes: { $retention: "0" } });
	expect(set).toEqual({ attributes: { $parentRunId: "wrun_00" } });
	expect(calls.map((call) => call.method)).toEqual(["events.create", "runs.setAttributes"]);
	expect(calls.find((call) => call.method === "runs.setAttributes")?.input).toMatchObject({ allowReservedAttributes: true });
});

test("passes queued messages and their options through", async () => {
	const { world, calls } = await fakeWorld(({ method }) => {
		if (method === "queue.queueBatch") return [{ messageId: "msg_01" }, { messageId: "msg_02" }];
		return { messageId: "msg_01" };
	});
	const message = { runId: "wrun_01", traceCarrier: {}, runInput: { workflowName: "workflow//example.com/app//Report", input: new Uint8Array([1]), specVersion: 9 } };
	await world.queue("__wkf_workflow_workflow//example.com/app//Report" as never, message as never, { deploymentId: "dpl_1", specVersion: 9, retentionSeconds: 60 });
	expect(calls.find((call) => call.method === "queue.queue")?.input).toEqual({
		queueName: "__wkf_workflow_workflow//example.com/app//Report",
		message,
		opts: { deploymentId: "dpl_1", specVersion: 9, retentionSeconds: 60 },
	});

	const results = await world.queueBatch("__wkf_workflow_workflow//example.com/app//Report" as never, [
		{ message: { runId: "wrun_01", runSpecVersion: 9 } as never },
		{ message: { runId: "wrun_02", runSpecVersion: 9 } as never, opts: { idempotencyKey: "key" } },
	]);
	expect(results).toEqual([{ messageId: "msg_01" }, { messageId: "msg_02" }]);
	expect(calls.find((call) => call.method === "queue.queueBatch")?.input).toEqual({
		queueName: "__wkf_workflow_workflow//example.com/app//Report",
		items: [{ message: { runId: "wrun_01", runSpecVersion: 9 } }, { message: { runId: "wrun_02", runSpecVersion: 9 }, opts: { idempotencyKey: "key" } }],
	});
});

test("runs lock ticks on a World that declares them", async () => {
	const at = 1_700_000_005_000;
	const { world, calls } = await fakeWorld(() => ({ lockHandoffs: [{ runId: "wrun_01", correlationId: "lock_01", fencingToken: 2 }], next: { id: "tick_01", at: new Date(at) } }), {
		capabilities: { lockTicks: true },
	});
	await expect(world.locks?.tick({ id: "tick_01", deploymentId: "dpl_1" })).resolves.toEqual({
		lockHandoffs: [{ runId: "wrun_01", correlationId: "lock_01", fencingToken: 2 }],
		next: { at },
	});
	expect(calls.at(-1)).toMatchObject({ method: "locks.tick", input: { id: "tick_01", deploymentId: "dpl_1" } });

	const { world: plain } = await fakeWorld(() => undefined);
	expect(plain.locks).toBeUndefined();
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
	for (let attempt = 0; refused.length < 2 && attempt < 3_000; attempt++) {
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
