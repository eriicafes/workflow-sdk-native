import { encode } from "cbor-x";
import { USAGE_READ_FAILED, USAGE_UNAVAILABLE } from "@workflow/world";
import { afterEach, expect, test, vi } from "vitest";
import { createWorld } from "../src/index.js";
import { type Call, fakeWorld, handshake, readCall, rpcContentType, rpcFailure, rpcResponse, url } from "./helpers.js";

afterEach(() => {
	vi.unstubAllEnvs();
});

test("makes the handshake first, with the protocol version, at the server's URL", async () => {
	const requests: { url: string; headers: Headers; body: unknown; call: Call }[] = [];
	const world = await createWorld({
		url: "https://workflow.example/v1/workflow/",
		fetch: async (url, init) => {
			const call = readCall(url, init);
			requests.push({ url: String(url), headers: new Headers(init?.headers), body: init?.body, call });
			return rpcResponse(call.method === "world.spec" ? handshake({ specVersion: 9 }) : { runId: "wrun_01", status: "completed" });
		},
	});
	await world.runs.get("wrun_01");
	expect(requests.map((request) => request.call)).toEqual([
		{ method: "world.spec", input: {} },
		{ method: "runs.get", input: { runId: "wrun_01" } },
	]);
	expect(requests.map((request) => request.headers.get("X-Workflow-RPC-Version"))).toEqual(["1", "1"]);
	expect(requests[0]?.url).toBe("https://workflow.example/v1/workflow/rpc/world.spec");
	expect(requests[0]?.body).toBeUndefined();
	expect(requests[0]?.headers.get("Content-Type")).toBe(rpcContentType);
	expect(world.specVersion).toBe(9);
	expect(world._spec).toMatchObject({ rpcVersion: 1, specVersion: 9, deploymentId: "dpl_1" });
});

test("leaves out the members of features the server does not serve", async () => {
	const { world } = await fakeWorld(() => undefined, { features: { unknown: true } });
	expect(world._spec.features).toEqual({
		analytics: false,
		usage: false,
		setAttributes: false,
		deleteData: false,
		regionalRunIds: false,
		manifest: false,
		streamRead: false,
		streamWriteSession: false,
		getMany: false,
		cancelMany: false,
		eventsFeed: false,
		maxQueueDelayMs: 0,
	});
	expect(world.runs.getMany).toBeUndefined();
	expect(world.runs.cancelMany).toBeUndefined();
	expect(world.events.subscribe).toBeUndefined();
	expect(world.analytics).toBeUndefined();
	expect(world.experimental_usage).toBeUndefined();
	expect(world.getManifest).toBeUndefined();
	expect(world.runs.experimentalSetAttributes).toBeUndefined();
	expect(world.runs.deleteDataMany).toBeUndefined();
	expect(world.resolveLatestDeploymentId).toBeUndefined();
	expect(world.capabilities).toEqual({});
	expect(world.streams.createWriteSession).toBeUndefined();
	expect(world).not.toHaveProperty("createRunId");
	expect(world.getEnvironment).toBeUndefined();
});

test("builds the members of the features the server serves", async () => {
	const { world } = await fakeWorld(() => undefined, {
		environment: "preview",
		capabilities: { deploymentAffinity: true },
		features: { streamWriteSession: true, analytics: true, usage: true, setAttributes: true, deleteData: true, manifest: true, streamRead: true, getMany: true, cancelMany: true, eventsFeed: true, maxQueueDelayMs: 900_000 },
	});
	expect(world.runs.getMany).toBeDefined();
	expect(world.runs.cancelMany).toBeDefined();
	expect(world.events.subscribe).toBeDefined();
	expect(world.analytics?.runs).toBeDefined();
	expect(world.analytics?.usage).toBeDefined();
	expect(world.experimental_usage).toBe(world.analytics?.usage);
	expect(world.getManifest).toBeDefined();
	expect(world.runs.experimentalSetAttributes).toBeDefined();
	expect(world.runs.deleteDataMany).toBeDefined();
	expect(world.resolveLatestDeploymentId).toBeDefined();
	expect(world.streams.createWriteSession).toBeDefined();
	expect(world.getEnvironment?.()).toBe("preview");
	expect(world._spec.features.maxQueueDelayMs).toBe(900_000);
});

test("reads and cancels runs in one call each when the server lists them", async () => {
	const run = { runId: "wrun_1", workflowName: "wf", status: "running", createdAt: new Date(0), updatedAt: new Date(0) };
	const { world, calls } = await fakeWorld(
		(call) =>
			call.method === "runs.getMany"
				? [run, null]
				: { summary: { requested: 1, cancelled: 1, alreadyCancelled: 0, notCancellable: 0, notFound: 0, failed: 0 }, results: [{ runId: "wrun_1", outcome: "cancelled" }] },
		{ features: { getMany: true, cancelMany: true } },
	);
	const runs = await world.runs.getMany?.(["wrun_1", "wrun_2"], { resolveData: "none" });
	expect(runs?.map((run) => run?.runId ?? null)).toEqual(["wrun_1", null]);
	const result = await world.runs.cancelMany?.({ runIds: ["wrun_1"], cancelReason: "done" });
	expect(result?.summary.cancelled).toBe(1);
	expect(calls).toMatchObject([
		{ method: "runs.getMany", input: { runIds: ["wrun_1", "wrun_2"], resolveData: "none" } },
		{ method: "runs.cancelMany", input: { runIds: ["wrun_1"], cancelReason: "done" } },
	]);
});

test("fails a listed batch the server refuses, without falling back", async () => {
	const { world, calls } = await fakeWorld(() => rpcFailure({ code: "invalid_argument", message: 'unknown method "runs.getMany"' }), { features: { getMany: true } });
	await expect(world.runs.getMany?.(["wrun_1"])).rejects.toMatchObject({ code: "invalid_argument" });
	expect(calls.map((call) => call.method)).toEqual(["runs.getMany"]);
});

test("follows a run's events while subscribed, and stops at once on unsubscribe", async () => {
	let push: ((bytes: Uint8Array) => void) | undefined;
	const requests: string[] = [];
	const world = await createWorld({
		url,
		headers: { Authorization: "Bearer secret" },
		fetch: async (input, init) => {
			if (init?.method === "POST") return rpcResponse(handshake({ features: { eventsFeed: true } }));
			requests.push(`${String(input)} ${new Headers(init?.headers).get("Authorization")}`);
			return new Response(
				new ReadableStream<Uint8Array>({
					start(controller) {
						push = (bytes) => controller.enqueue(bytes);
					},
				}),
			);
		},
	});
	const events: string[] = [];
	const errors: unknown[] = [];
	const unsubscribe = world.events.subscribe?.("wrun 1", 2, (event) => events.push(event.eventId), { onError: (error) => errors.push(error) });
	await vi.waitFor(() => expect(push).toBeDefined());
	push?.(feedFrame({ type: "ping" }));
	push?.(feedFrame({ type: "events" }, encode([feedEvent(3)])));
	await vi.waitFor(() => expect(events).toEqual(["evnt_00000000000000000000000003"]));
	unsubscribe?.();
	push?.(feedFrame({ type: "events" }, encode([feedEvent(4)])));
	await new Promise((resolve) => setTimeout(resolve, 10));
	expect(events).toEqual(["evnt_00000000000000000000000003"]);
	expect(errors).toEqual([]);
	expect(requests).toEqual([`${url}/rpc/events.subscribe?runId=wrun+1&afterSlot=2 Bearer secret`]);
});

test("uses the server's capabilities as the World's, as the SDK parses them", async () => {
	const capabilities = { hookRetention: { active: true }, atomicStartHook: { active: false }, maxConcurrency: true, inBandFence: true, hookForceClaim: true, hookResumeDedup: true };
	const { world } = await fakeWorld(() => undefined, { capabilities: { ...capabilities, someday: true, inBandFence: "yes" } });
	// An unknown capability is dropped, and a malformed one reads as absent.
	const { inBandFence: _, ...known } = capabilities;
	expect(world.capabilities).toEqual(known);
});

test("reads the deployment on every call", async () => {
	let deployment = 0;
	const { world, calls } = await fakeWorld(() => `dpl_${++deployment}`);
	await expect(world.getDeploymentId()).resolves.toBe("dpl_1");
	await expect(world.getDeploymentId()).resolves.toBe("dpl_2");
	expect(calls.map((call) => call.method)).toEqual(["world.getDeploymentId", "world.getDeploymentId"]);
});

test("reports its own deployment from the deploymentId option or WORKFLOW_REMOTE_DEPLOYMENT_ID", async () => {
	const option = await fakeWorld(() => "dpl_server", {}, { deploymentId: "dpl_app" });
	await expect(option.world.getDeploymentId()).resolves.toBe("dpl_app");
	expect(option.calls).toEqual([]);

	vi.stubEnv("WORKFLOW_REMOTE_DEPLOYMENT_ID", "dpl_env");
	const env = await fakeWorld(() => "dpl_server");
	await expect(env.world.getDeploymentId()).resolves.toBe("dpl_env");

	vi.stubEnv("WORKFLOW_REMOTE_DEPLOYMENT_ID", "");
	const server = await fakeWorld(() => "dpl_server");
	await expect(server.world.getDeploymentId()).resolves.toBe("dpl_server");
});

test("reads its URL and token from WORKFLOW_REMOTE_URL and WORKFLOW_REMOTE_TOKEN", async () => {
	const authorization = async (options: Parameters<typeof createWorld>[0]) => {
		let header: string | null = null;
		let url = "";
		await createWorld({
			...options,
			fetch: async (requestURL, init) => {
				url = String(requestURL);
				header = new Headers(init?.headers).get("Authorization");
				return rpcResponse(handshake());
			},
		});
		return { url, header };
	};

	vi.stubEnv("WORKFLOW_REMOTE_URL", "");
	vi.stubEnv("WORKFLOW_REMOTE_TOKEN", "");
	await expect(authorization({})).rejects.toThrow("world-remote: url is required");
	vi.stubEnv("WORKFLOW_REMOTE_URL", "https://env.example/v1/workflow");
	expect(await authorization({})).toEqual({ url: "https://env.example/v1/workflow/rpc/world.spec", header: null });
	expect(await authorization({ url: "https://option.example/x" })).toMatchObject({ url: "https://option.example/x/rpc/world.spec" });
	expect(await authorization({ token: "option" })).toMatchObject({ header: "Bearer option" });

	vi.stubEnv("WORKFLOW_REMOTE_TOKEN", "env");
	expect(await authorization({})).toMatchObject({ header: "Bearer env" });
	expect(await authorization({ token: "option" })).toMatchObject({ header: "Bearer option" });
	expect(await authorization({ headers: { Authorization: "Basic custom" } })).toMatchObject({ header: "Basic custom" });
});

test("checks deliveries against the token from WORKFLOW_REMOTE_TOKEN", async () => {
	vi.stubEnv("WORKFLOW_REMOTE_TOKEN", "env");
	const { world } = await fakeWorld(() => undefined);
	const route = world.createQueueHandler("__wkf_workflow_", async () => undefined);
	const delivery = (authorization: string) =>
		new Request("http://app/.well-known/workflow/v1/flow", {
			method: "POST",
			headers: { Authorization: authorization, "x-vqs-queue-name": "__wkf_workflow_x", "x-vqs-message-id": "msg_x" },
			body: "{}",
		});
	expect((await route(delivery("Bearer other"))).status).toBe(401);
	expect((await route(delivery("Bearer env"))).status).toBe(200);
});

test("refuses every delivery without a token or authorizeDelivery", async () => {
	vi.stubEnv("WORKFLOW_REMOTE_TOKEN", "");
	const delivery = () =>
		new Request("http://app/.well-known/workflow/v1/flow", {
			method: "POST",
			headers: { Authorization: "Bearer ", "x-vqs-queue-name": "__wkf_workflow_x", "x-vqs-message-id": "msg_x" },
			body: "{}",
		});
	const { world: closed } = await fakeWorld(() => undefined);
	expect((await closed.createQueueHandler("__wkf_workflow_", async () => undefined)(delivery())).status).toBe(401);
	const { world: open } = await fakeWorld(() => undefined, {}, { authorizeDelivery: () => true });
	expect((await open.createQueueHandler("__wkf_workflow_", async () => undefined)(delivery())).status).toBe(200);
});

test("reports a run's event ceiling only when the World has one", async () => {
	let maxEvents = 0;
	const { world } = await fakeWorld(() => ({ data: [], hasMore: false, maxEvents, snapshot: { seq: 0, seqInBand: 0 } }));
	// The SDK reads a maxEvents of 0 as a ceiling of zero events.
	expect(await world.events.list({ runId: "wrun_01" } as never)).not.toHaveProperty("maxEvents");
	maxEvents = 25_000;
	expect(await world.events.list({ runId: "wrun_01" } as never)).toMatchObject({ maxEvents: 25_000 });
});

test("reads lists a server sends as null as empty", async () => {
	const { world } = await fakeWorld(
		({ method }) => {
			if (method === "streams.list" || method === "analytics.events.getMany" || method === "queue.queueBatch") {
				return null;
			}
			return { data: null, hasMore: false, snapshot: { seq: 0, seqInBand: 0 } };
		},
		{ features: { analytics: true } },
	);
	expect((await world.events.list({ runId: "wrun_01" } as never)).data).toEqual([]);
	expect((await world.events.listByCorrelationId({ runId: "wrun_01", correlationId: "hook_01" } as never)).data).toEqual([]);
	expect((await world.runs.list()).data).toEqual([]);
	expect((await world.steps.list({ runId: "wrun_01" } as never)).data).toEqual([]);
	expect((await world.hooks.list({ runId: "wrun_01" } as never)).data).toEqual([]);
	expect(await world.streams.list("wrun_01")).toEqual([]);
	expect((await world.analytics!.runs.list()).data).toEqual([]);
	expect((await world.analytics!.events.list({ runId: "wrun_01" } as never)).data).toEqual([]);
	expect(await world.analytics!.events.getMany("wrun_01", ["evnt_01"])).toEqual([]);
	expect(await world.queueBatch("__wkf_workflow_x" as never, [])).toEqual([]);
});

test("waits for a terminal run across bounded requests", async () => {
	const { world, calls } = await fakeWorld(() => ({ runId: "wrun_01", status: calls.length < 3 ? "running" : "completed" }));
	const run = await world.runs.waitForTerminalStatus!("wrun_01");
	expect(run.status).toBe("completed");
	// Nanoseconds past 2^32 travel as 64-bit integers.
	expect(calls.map((call) => call.input.timeout)).toEqual([10_000_000_000n, 10_000_000_000n, 10_000_000_000n]);
});

test("reads a run's encryption key", async () => {
	const { world, calls } = await fakeWorld(({ method, input }) => {
		expect(method).toBe("runs.getEncryptionKey");
		return input.runId === "wrun_plain" ? null : new Uint8Array(32).fill(7);
	});
	expect(await world.getEncryptionKeyForRun("wrun_01", { deploymentId: "dpl_1" })).toEqual(new Uint8Array(32).fill(7));
	expect(await world.getEncryptionKeyForRun("wrun_plain")).toBeUndefined();
	expect(calls.map((call) => call.input)).toEqual([
		{ runId: "wrun_01", deploymentId: "dpl_1" },
		{ runId: "wrun_plain", deploymentId: "" },
	]);
});

test("deletes run data, and reports deleted runs as expired", async () => {
	const { world, calls } = await fakeWorld(
		({ method }) => {
			if (method === "runs.get") {
				return { runId: "wrun_01", status: "completed", expiredAt: new Date("2026-01-02T03:04:05Z"), startedAt: null, completedAt: null };
			}
			return {
				summary: { requested: 2, deleted: 1, alreadyDeleted: 0, skipped: 1, notCreated: 0, notFound: 0, failed: 0 },
				results: [
					{ runId: "wrun_01", outcome: "deleted" },
					{ runId: "wrun_02", outcome: "skipped", reason: "run_not_terminal", status: "running" },
				],
			};
		},
		{ features: { deleteData: true } },
	);
	const result = await world.runs.deleteDataMany!({ runIds: ["wrun_01", "wrun_02"] });
	expect(calls[0]).toMatchObject({ method: "runs.deleteDataMany", input: { runIds: ["wrun_01", "wrun_02"] } });
	expect(result).toEqual({
		summary: { requested: 2, deleted: 1, alreadyDeleted: 0, skipped: 1, notCreated: 0, notFound: 0, failed: 0 },
		results: [
			{ runId: "wrun_01", outcome: "deleted" },
			{ runId: "wrun_02", outcome: "skipped", reason: "run_not_terminal", status: "running" },
		],
	});
	const run = await world.runs.get("wrun_01");
	expect(run.expiredAt).toEqual(new Date("2026-01-02T03:04:05Z"));
});

test("builds a run's usage from the World's aggregates", async () => {
	const aggregates = {
		runId: "wrun_01",
		status: "completed",
		workflowName: "order",
		eventGroups: [
			{ eventType: "run_created", events: 1, bytes: 10 },
			{ eventType: "run_completed", events: 1, bytes: 5 },
		],
		stepGroups: [{ stepName: "charge", steps: 1, events: 3, created: 1, started: 1, completed: 1, failed: 0, retries: 0, restarts: 0, bytes: 7 }],
		hookGroups: null,
		streamBytes: 0,
		calls: { wait: 0 },
		dataPurged: false,
	};
	const { world, calls } = await fakeWorld(() => aggregates, { features: { usage: true } });
	// Without analytics, usage is read under its earlier name.
	expect(world.analytics).toBeUndefined();
	const usage = await world.experimental_usage!.getRun("wrun_01");
	expect(calls).toMatchObject([{ method: "analytics.usage.getRun", input: { runId: "wrun_01" } }]);
	expect(usage.runId).toBe("wrun_01");
	expect(usage).toMatchObject({ status: "completed", workflowName: "order" });
	expect(JSON.stringify(usage)).toContain("charge");
});

test("reports usage failures with the codes the SDK's readers check", async () => {
	const failures: Record<string, Record<string, unknown>> = {
		wrun_unavailable: { code: "unimplemented", message: "no usage", sentinel: "usage_unavailable" },
		wrun_failed: { code: "internal", message: "failed", sentinel: "usage_read_failed" },
		wrun_chained: { code: "deadline_exceeded", message: "slow", sentinel: "deadline_exceeded", also: [{ sentinel: "usage_read_failed" }] },
		wrun_missing: { code: "not_found", message: "no run", sentinel: "run_not_found" },
	};
	const { world } = await fakeWorld(({ input }) => rpcFailure(failures[input.runId as string]!), { features: { analytics: true, usage: true } });
	const usage = world.analytics!.usage!;
	await expect(usage.getRun("wrun_unavailable")).rejects.toMatchObject({ code: USAGE_UNAVAILABLE, status: 501 });
	await expect(usage.getRun("wrun_failed")).rejects.toMatchObject({ code: USAGE_READ_FAILED, status: 500 });
	await expect(usage.getRun("wrun_chained")).rejects.toMatchObject({ code: USAGE_READ_FAILED, status: 504 });
	await expect(usage.getRun("wrun_missing")).rejects.toMatchObject({ name: "WorkflowRunNotFoundError", code: "not_found" });
});

test("reads the manifest unchanged", async () => {
	const manifest = {
		version: "1.0.0",
		workflows: { "example.com/app": { Order: { workflowId: "workflow//example.com/app//Order", graph: { nodes: [], edges: [] } } } },
		steps: { "example.com/app": { charge: { stepId: "step//example.com/app//charge" } } },
	};
	const { world, calls } = await fakeWorld(() => manifest, { features: { manifest: true } });
	expect(await world.getManifest!()).toEqual(manifest);
	expect(calls).toMatchObject([{ method: "world.getManifest" }]);
});

// feedFrame returns an event feed frame.
function feedFrame(meta: Record<string, unknown>, body: Uint8Array = new Uint8Array()): Uint8Array {
	const encoded = encode(meta);
	const frame = new Uint8Array(8 + encoded.byteLength + body.byteLength);
	const view = new DataView(frame.buffer);
	view.setUint32(0, encoded.byteLength);
	frame.set(encoded, 4);
	view.setUint32(4 + encoded.byteLength, body.byteLength);
	frame.set(body, 8 + encoded.byteLength);
	return frame;
}

// feedEvent returns a run_cancelled event at slot, as the RPC encodes it.
function feedEvent(slot: number): Record<string, unknown> {
	return { runId: "wrun 1", eventId: `evnt_${String(slot).padStart(26, "0")}`, eventType: "run_cancelled", createdAt: new Date(0), specVersion: 9 };
}
