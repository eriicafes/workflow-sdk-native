import { expect, test } from "vitest";
import { RemoteWorldError } from "../src/index.js";
import { eventData, fakeWorld, rpcFailure } from "./helpers.js";

test("raises structured RPC errors", async () => {
	const { world } = await fakeWorld(() => rpcFailure({ code: "not_found", message: "workflow: run not found", sentinel: "run_not_found" }));
	await expect(world.runs.get("wrun_missing")).rejects.toMatchObject({
		code: "not_found",
		status: 404,
		sentinel: "run_not_found",
		name: "WorkflowRunNotFoundError",
	});
});

test("sends and reads keys as written, without converting them", async () => {
	const { world, calls } = await fakeWorld(({ method }) => {
		switch (method) {
			case "runs.get":
				return { runId: "wrun_01", workflowName: "workflow//example.com/app/workflows//PublishReport", attributes: { "Order_ID": "42", runId: "x" } };
			case "steps.list":
				return {
					data: [
						{ stepId: "step_01", stepName: "step//example.com/app/flows//writeDraft" },
						{ stepId: "step_02", stepName: "step//example.com/app/flows//PublishReport.func1" },
						{ stepId: "step_03", stepName: "step//./src/jobs//send" },
					],
					hasMore: false,
				};
			default:
				return { event: { runId: "wrun_01", eventId: "evnt_01", eventType: "run_created", data: null }, run: { runId: "wrun_01" }, allocated: 1 };
		}
	});

	const run = await world.runs.get("wrun_01");
	expect(calls[0]).toMatchObject({ method: "runs.get", input: { runId: "wrun_01" } });
	expect(run.workflowName).toBe("workflow//example.com/app/workflows//PublishReport");
	expect(run.attributes).toEqual({ "Order_ID": "42", runId: "x" });

	const steps = await world.steps.list({ runId: "wrun_01" } as never);
	expect(steps.data.map((step) => step.stepName)).toEqual([
		"step//example.com/app/flows//writeDraft",
		"step//example.com/app/flows//PublishReport.func1",
		"step//./src/jobs//send",
	]);

	await world.events.create(null, {
		eventType: "run_created",
		eventData: { workflowName: run.workflowName, input: new Uint8Array(), attributes: { "Order_ID": "42" } },
	} as never);
	const created = calls.find((call) => call.method === "events.create");
	expect(created?.input).toMatchObject({ runId: "", event: { eventType: "run_created" } });
	expect(eventData(created)).toMatchObject({
		workflowName: "workflow//example.com/app/workflows//PublishReport",
		attributes: { "Order_ID": "42" },
	});
});

test("raises a throttled RPC failure as the SDK's ThrottleError", async () => {
	const { world } = await fakeWorld(() => rpcFailure({ code: "resource_exhausted", message: "busy", sentinel: "throttled", retryAfter: 2_500_000_000 }), { features: { deleteData: true } });
	await expect(world.runs.deleteDataMany!({ runIds: ["wrun_01"] })).rejects.toMatchObject({ name: "ThrottleError", retryAfter: 3, status: 429 });
});

test("reports World failures as the SDK's error classes with their fields", async () => {
	const failures: Record<string, Record<string, unknown>> = {
		wrun_claimed: { code: "conflict", message: "taken", sentinel: "hook_force_claimed", details: { token: "tok", runId: "wrun_new", hookId: "hook_new" } },
		wrun_fenced: { code: "conflict", message: "stale", sentinel: "in_band_superseded", sdkCode: "in-band-superseded", status: 412, details: { seq: 9, seqInBand: 4 } },
		wrun_conflict: { code: "conflict", message: "held", sentinel: "hook_conflict", conflictingRunId: "wrun_owner", details: { token: "tok", runId: "wrun_owner", start: false } },
		wrun_step: { code: "not_found", message: "no step", sentinel: "step_not_found" },
		wrun_chain: { code: "conflict", message: "chain", sentinel: "hook_conflict", also: [{ sentinel: "entity_conflict" }] },
	};
	const { world } = await fakeWorld(({ input }) => rpcFailure(failures[input.runId as string]!));
	await expect(world.runs.get("wrun_claimed")).rejects.toMatchObject({ name: "HookForceClaimedError", token: "tok", claimedByRunId: "wrun_new", claimedByHookId: "hook_new" });
	await expect(world.runs.get("wrun_fenced")).rejects.toMatchObject({ name: "InBandSupersededError", status: 412, seq: 9, seqInBand: 4 });
	await expect(world.runs.get("wrun_conflict")).rejects.toMatchObject({ name: "HookConflictError", token: "tok", conflictingRunId: "wrun_owner" });
	// A failure without a class of its own is the SDK's WorkflowWorldError,
	// whose status callers read.
	await expect(world.runs.get("wrun_step")).rejects.toMatchObject({ name: "WorkflowWorldError", status: 404 });
	await expect(world.runs.get("wrun_step")).rejects.toBeInstanceOf(RemoteWorldError);
	const chained = await world.runs.get("wrun_chain").catch((error: RemoteWorldError) => error);
	expect(chained).toMatchObject({ sentinel: "hook_conflict", also: ["entity_conflict"] });
	expect((chained as RemoteWorldError).is("entity_conflict")).toBe(true);
});

test("reads the lock fields of a lock write's answer and refusal", async () => {
	const at = new Date(1_700_000_000_000);
	const handoff = { runId: "wrun_waiter", correlationId: "lock_01", fencingToken: 3 };
	const { world } = await fakeWorld(({ input }) => {
		const event = (input as { event: { correlationId: string } }).event;
		if (event.correlationId === "lock_refused") {
			return rpcFailure({ code: "too_early", message: "waiting", sentinel: "too_early", details: { retryAt: at, lockTick: { id: "lt:1", at }, lockHandoffs: [handoff] } });
		}
		return { event: { runId: "wrun_01", eventId: "evnt_01", eventType: "lock_created", correlationId: "lock_02", createdAt: at, specVersion: 11 }, allocated: 1, lockHandoffs: [handoff], lockTick: { id: "lt:1", at } };
	});
	const write = (correlationId: string) => world.events.create("wrun_01", { eventType: "lock_created", correlationId, eventData: { key: "k", concurrency: 1, leaseTtlMs: 60_000 } } as never);
	await expect(write("lock_02")).resolves.toMatchObject({ lockHandoffs: [handoff], lockTick: { id: "lt:1", at: at.getTime() } });
	await expect(write("lock_refused")).rejects.toMatchObject({ name: "TooEarlyError", retryAt: at, lockTick: { id: "lt:1", at: at.getTime() }, lockHandoffs: [handoff] });
});

test("reports a lock write refused for good by its Workflow SDK code", async () => {
	const { world } = await fakeWorld(() => rpcFailure({ code: "invalid_argument", message: "not held", sentinel: "lock-not-held", sdkCode: "lock-not-held", status: 422, details: { code: "lock-not-held", message: "not held" } }));
	const release = world.events.create("wrun_01", { eventType: "lock_released", correlationId: "lock_01", eventData: { fencingToken: 7 } } as never);
	await expect(release).rejects.toMatchObject({ name: "WorkflowWorldError", code: "lock-not-held", sentinel: "lock-not-held", status: 422 });
});

test("reports a transport failure with its status", async () => {
	const { world } = await fakeWorld(() => new Response("unauthorized", { status: 401 }));
	await expect(world.runs.get("wrun_01")).rejects.toMatchObject({ name: "WorkflowWorldError", code: "http_error", status: 401, message: "world-remote: RPC request failed with 401" });
});

test("reports the Workflow SDK's code and status of a failure", async () => {
	const { world } = await fakeWorld(() => rpcFailure({ code: "conflict", message: "in band only", sentinel: "wait_completion_out_of_band", sdkCode: "wait-completion-in-band-only" }));
	await expect(world.runs.get("wrun_01")).rejects.toMatchObject({ name: "WorkflowWorldError", code: "wait-completion-in-band-only", status: 409 });
});
