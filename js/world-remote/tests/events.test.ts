import { EventSchema, HOOK_RESUME_DEDUP_VERSION, HookSchema } from "@workflow/world";
import { decode } from "cbor-x";
import { expect, test } from "vitest";
import { encodeEventData } from "../src/events.js";
import { RemoteWorldError } from "../src/index.js";
import { eventData, fakeWorld, rpcFailure, text } from "./helpers.js";

test("exposes stored event data as eventData", async () => {
	const data = encodeEventData({ stepName: "step//example.com/app/flows//writeDraft", input: text("devl") });
	const { world, calls } = await fakeWorld(() => ({
		data: [
			{ eventId: "evnt_01", eventType: "step_created", correlationId: "step_01", data },
			{ eventId: "evnt_02", eventType: "hook_received", correlationId: "hook_01", data: encodeEventData({ payload: new Uint8Array([1, 2]) }) },
			{ eventId: "evnt_03", eventType: "run_started", correlationId: "", data: null },
		],
		hasMore: false,
		snapshot: { seq: 3, seqInBand: 2 },
	}));

	const events = await world.events.list({ runId: "wrun_01" } as never);
	expect(calls.map((call) => call.method)).toEqual(["events.list"]);
	expect(events.data.map((event) => (event as { eventData?: unknown }).eventData)).toEqual([
		{ stepName: "step//example.com/app/flows//writeDraft", input: text("devl") },
		{ payload: new Uint8Array([1, 2]) },
		undefined,
	]);
	expect(events.data[0]).not.toHaveProperty("data");
	expect(events.snapshot).toEqual({ seq: 3, seqInBand: 2 });
});

test("writes event data as CBOR and shapes event results like the Workflow SDK", async () => {
	const { world, calls } = await fakeWorld(({ method, input }) => {
		switch (method) {
			case "events.create":
				return {
					event: { runId: "wrun_01", eventId: "evnt_02", eventType: "step_created", correlationId: "step_01", data: (input.event as Record<string, unknown>).data },
					step: { stepId: "step_01", stepName: "step//example.com/app/flows//write" },
					stepCreated: true,
					allocated: 1,
					events: [],
					hasMore: false,
				};
			default:
				return {
					results: [
						{ status: 410, error: "run-expired", message: "workflow: run is terminal", failure: { code: "conflict", message: "workflow: run is terminal", sentinel: "run_expired", sdkCode: "run-expired", status: 410 } },
						{ status: 200, event: { runId: "wrun_01", eventId: "evnt_03", eventType: "wait_created", correlationId: "wait_01", data: null } },
					],
				};
		}
		}, { features: { createBatch: true } });

	const result = await world.events.create(
		"wrun_01",
		{ eventType: "step_created", correlationId: "step_01", eventData: { stepName: "write", input: new Uint8Array([1, 2]) } } as never,
		{ inBand: true, expectedSeqInBand: 4, replayEventObserver: () => {} } as never,
	);
	const sent = calls.find((call) => call.method === "events.create")?.input;
	expect(decode((sent?.event as Record<string, unknown>).data as Uint8Array)).toEqual({ stepName: "write", input: new Uint8Array([1, 2]) });
	expect(sent?.options).toEqual({ inBand: true, expectedSeqInBand: 4 });
	expect(result).toMatchObject({
		event: { eventId: "evnt_02", eventData: { stepName: "write", input: new Uint8Array([1, 2]) } },
		step: { stepId: "step_01", stepName: "step//example.com/app/flows//write" },
		stepCreated: true,
		allocated: 1,
		events: [],
		cursor: null,
		hasMore: false,
	});

	const batch = await world.events.createBatch!("wrun_01", [
		{ event: { eventType: "run_cancelled" } },
		{ event: { eventType: "wait_created", correlationId: "wait_01", eventData: { resumeAt: new Date(0) } } },
	] as never);
	expect(batch.results).toEqual([
		{ status: 410, error: "run-expired", message: "workflow: run is terminal" },
		{ status: 200, event: { runId: "wrun_01", eventId: "evnt_03", eventType: "wait_created", correlationId: "wait_01" }, run: undefined, step: undefined },
	]);
});

test("creates a start hook with its run and reports a refused one as the SDK's HookConflictError", async () => {
	const { world, calls } = await fakeWorld(
		({ input }) => {
			switch (input.runId) {
				case "wrun_02":
					return rpcFailure({ code: "conflict", message: "taken", sentinel: "hook_conflict", conflictingRunId: "wrun_01" });
				case "wrun_03":
					return rpcFailure({ code: "invalid_argument", message: "too old", sentinel: "start_hook_rejected", sdkCode: "START_HOOK_ADMISSION_REJECTED" });
				case "wrun_04":
					return { event: { runId: "wrun_04", eventId: "evnt_01", eventType: "run_created", data: null }, run: { runId: "wrun_04", startedAt: null, completedAt: null, startHook: { token: "tok", hookId: "hook_04" } }, allocated: 1 };
				case "wrun_05":
					return rpcFailure({ code: "invalid_argument", message: "off", sentinel: "start_hook_disabled", sdkCode: "START_HOOK_ADMISSION_DISABLED" });
				default:
					return { event: { runId: "wrun_01", eventId: "evnt_01", eventType: "run_created", data: null }, run: { runId: "wrun_01", startedAt: null, completedAt: null }, allocated: 1 };
			}
		},
		{ capabilities: { atomicStartHook: { active: true } } },
	);
	expect(world.capabilities).toMatchObject({ atomicStartHook: { active: true } });
	const create = (runId: string) =>
		world.events.create(runId, {
			eventType: "run_created",
			specVersion: 9,
			eventData: { workflowName: "wf", input: new Uint8Array(), startHook: { token: "tok" } },
		} as never);
	const created = (await create("wrun_01")) as { run?: { startHook?: { token: string; hookId: string } } };
	expect(eventData(calls[0]).startHook).toEqual({ token: "tok" });
	expect(created.run?.startHook).toEqual({ token: "tok", hookId: "hook_01" });
	await expect(create("wrun_02")).rejects.toMatchObject({ name: "HookConflictError", token: "tok", conflictingRunId: "wrun_01" });
	await expect(create("wrun_03")).rejects.toMatchObject({ name: "WorkflowWorldError", code: "START_HOOK_ADMISSION_REJECTED" });
	const echoed = (await create("wrun_04")) as { run?: { startHook?: { token: string; hookId: string } } };
	expect(echoed.run?.startHook).toMatchObject({ token: "tok", hookId: "hook_04" });
	// A World whose admission is switched off decided nothing, which the
	// SDK's start() tells from a rejection by the code.
	await expect(create("wrun_05")).rejects.toMatchObject({ name: "WorkflowWorldError", code: "START_HOOK_ADMISSION_DISABLED", status: 400 });
});

test("reports a hook's resume deduplication and event times as Dates, and stores names as written", async () => {
	const now = new Date();
	const stored: Uint8Array[] = [];
	const { world } = await fakeWorld(
		({ method, input }) => {
			switch (method) {
				case "world.resolveLatestDeploymentId":
					return "dpl_latest";
				case "hooks.getByToken":
					return { runId: "wrun_01", hookId: "hook_01", token: "tok", metadata: null, isWebhook: false, specVersion: 9, resumeCapabilities: { hookResumeDedupVersion: 1 }, createdAt: now };
				case "hooks.get":
					return { runId: "wrun_01", hookId: "hook_01", token: "tok", metadata: null, isWebhook: false, specVersion: 9, createdAt: now };
				case "events.create":
					stored.push((input.event as { data: Uint8Array }).data);
					return { allocated: 1 };
				default:
					return {
						data: [
							{ runId: "wrun_01", eventId: "evnt_01", eventType: "run_created", correlationId: "", data: encodeEventData({ workflowName: "app.Report", input: text("devl"), deploymentId: "", startHook: { token: "tok", tokenRetentionUntil: new Date("2026-01-02T03:04:05Z") } }), createdAt: now, specVersion: 9 },
							{ runId: "wrun_01", eventId: "evnt_02", eventType: "wait_created", correlationId: "wait_01", data: encodeEventData({ resumeAt: new Date("2026-01-02T03:04:05.5Z") }), createdAt: now, specVersion: 9 },
							{ runId: "wrun_01", eventId: "evnt_03", eventType: "step_retrying", correlationId: "step_01", data: encodeEventData({ error: new Uint8Array(), retryAfter: new Date("2026-01-02T03:04:05Z") }), createdAt: now, specVersion: 9 },
						],
						hasMore: false,
						snapshot: { seq: 3, seqInBand: 3 },
					};
			}
		},
		{ capabilities: { deploymentAffinity: true } },
	);
	// A World that deduplicates resumes says so on the hook read by token,
	// as the SDK's resumeHook reads it.
	const byToken = await world.hooks.getByToken("tok");
	expect(byToken.resumeCapabilities).toEqual({ hookResumeDedupVersion: HOOK_RESUME_DEDUP_VERSION });
	expect(HookSchema.safeParse(byToken).error).toBeUndefined();
	expect(await world.hooks.get("hook_01")).not.toHaveProperty("resumeCapabilities");

	const events = await world.events.list({ runId: "wrun_01" } as never);
	const data = events.data.map((event) => (event as { eventData: Record<string, unknown> }).eventData);
	expect((data[0]?.startHook as Record<string, unknown>).tokenRetentionUntil).toEqual(new Date("2026-01-02T03:04:05Z"));
	expect(data[1]?.resumeAt).toEqual(new Date("2026-01-02T03:04:05.5Z"));
	expect(data[2]?.retryAfter).toEqual(new Date("2026-01-02T03:04:05Z"));
	// An event about the run has no correlation ID.
	expect(events.data[0]).not.toHaveProperty("correlationId");
	expect(events.data[1]?.correlationId).toBe("wait_01");
	for (const event of events.data.slice(0, 2)) {
		expect(EventSchema.safeParse(event).error).toBeUndefined();
	}

	// A resume names its run's workflow, which is stored as written.
	await world.events.create("wrun_01", { eventType: "hook_received", correlationId: "hook_01", eventData: { token: "tok", workflowName: "workflow//example.com/app//Report", payload: new Uint8Array([1]) } } as never);
	expect(decode(stored[0])).toEqual({ token: "tok", workflowName: "workflow//example.com/app//Report", payload: new Uint8Array([1]) });

	await expect(world.resolveLatestDeploymentId?.()).resolves.toBe("dpl_latest");
	expect(world.isDeploymentUnavailableError(new RemoteWorldError("internal", "gone", 500, "deployment_unavailable"))).toBe(true);
	expect(world.isDeploymentUnavailableError(new RemoteWorldError("internal", "boom", 500))).toBe(false);
});

test("lists events by correlation ID with the method's camel case name", async () => {
	const { world, calls } = await fakeWorld(() => ({ data: null, hasMore: false }));
	expect((await world.events.listByCorrelationId({ runId: "wrun_01", correlationId: "hook_01" } as never)).data).toEqual([]);
	expect(calls).toMatchObject([{ method: "events.listByCorrelationId", input: { runId: "wrun_01", correlationId: "hook_01" } }]);
});

test("reads the times of lock and rate limit events as Dates", async () => {
	const time = "2026-01-02T03:04:05.000Z";
	const names = ["acquireAt", "expiresAt", "retryAt", "heldAt", "leaseExpiresAt"];
	const data = encodeEventData({ key: "k", ...Object.fromEntries(names.map((name) => [name, new Date(time)])) });
	const { world } = await fakeWorld(() => ({ runId: "wrun_01", eventId: "evnt_01", eventType: "lock_acquired", correlationId: "lock_01", data }));
	const event = await world.events.get("wrun_01", "evnt_01");
	expect((event as { eventData: unknown }).eventData).toEqual({ key: "k", ...Object.fromEntries(names.map((name) => [name, new Date(time)])) });
});

test("sends a write's preload and divergence options, and returns the run's event limit", async () => {
	let maxEvents = 25_000;
	const { world, calls } = await fakeWorld(() => ({ stepCreated: false, maxEvents }));
	const options = { skipPreload: true, replayDivergenceCount: 2, replayDivergenceEventIds: ["evnt_02"] } as const;
	const start = () => world.events.create("wrun_01", { eventType: "run_started" }, options);
	expect(await start()).toMatchObject({ maxEvents: 25_000 });
	expect(calls[0].input.options).toEqual(options);
	maxEvents = 0;
	expect(await start()).not.toHaveProperty("maxEvents");
});

test("refuses a resume that requires deduplication on a World that does not declare it", async () => {
	const event = { eventType: "hook_received", correlationId: "hook_01", eventData: { payload: text("p") } } as never;
	const options = { resumeId: "resume_01", requireHookResumeDedup: true };
	const without = await fakeWorld(() => ({}), { capabilities: { resolvedHookResume: true } });
	await expect(without.world.events.create("wrun_01", event, options)).rejects.toMatchObject({ name: "WorkflowWorldError", status: 400 });
	expect(without.calls).toEqual([]);
	const declared = await fakeWorld(() => ({}), { capabilities: { hookResumeDedup: true } });
	await declared.world.events.create("wrun_01", event, options);
	expect(declared.calls[0].input.options).toEqual({ resumeId: "resume_01" });
});
