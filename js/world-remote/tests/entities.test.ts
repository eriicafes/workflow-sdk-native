import { HookSchema, StepSchema, WorkflowRunSchema } from "@workflow/world";
import { expect, test } from "vitest";
import { eventData, fakeWorld } from "./helpers.js";

test("passes run and step payloads through in the Workflow SDK's format", async () => {
	const json = (value: unknown) => new TextEncoder().encode("devl" + JSON.stringify([value]));
	const { world } = await fakeWorld(({ method, input }) => {
		switch (method) {
			case "runs.get":
				if (input.runId === "wrun_09") {
					return { runId: "wrun_09", status: "running", specVersion: 9 };
				}
				return { runId: "wrun_01", status: "failed", input: json({ topic: "go" }), error: json({ message: "boom", chain: [] }) };
			default:
				return { runId: "wrun_01", stepId: "step_01", status: "completed", input: json(1), output: json("done") };
		}
	});
	const run = await world.runs.get("wrun_01");
	expect(run.input).toEqual(json({ topic: "go" }));
	expect(run.error).toEqual(json({ message: "boom", chain: [] }));
	// A run the World recorded no version for has none, rather than the SDK's.
	expect(run).not.toHaveProperty("specVersion");
	const recorded = await world.runs.get("wrun_09");
	expect(recorded.specVersion).toBe(9);
	const step = await world.steps.get("wrun_01", "step_01");
	expect(step.input).toEqual(json(1));
	expect(step.output).toEqual(json("done"));
});

test("passes a run's executionContext through with its keys as written", async () => {
	const { world, calls } = await fakeWorld(({ method }) => {
		if (method === "runs.get") {
			return { runId: "wrun_01", executionContext: { replayed_from: "wrun_00", RunID: "x" }, startedAt: null, completedAt: null };
		}
		return { event: { runId: "wrun_01", eventId: "evnt_01", eventType: "run_created", data: null }, allocated: 1 };
	});
	await world.events.create("wrun_01", {
		eventType: "run_created",
		specVersion: 9,
		eventData: { workflowName: "wf", input: new Uint8Array(), executionContext: { replayed_from: "wrun_00", RunID: "x" } },
	} as never);
	expect(eventData(calls[0]).executionContext).toEqual({ replayed_from: "wrun_00", RunID: "x" });
	const run = await world.runs.get("wrun_01");
	expect(run.executionContext).toEqual({ replayed_from: "wrun_00", RunID: "x" });
});

test("shapes hooks, runs and steps so the SDK's schemas accept them", async () => {
	const now = new Date();
	const { world } = await fakeWorld(({ method }) => {
		switch (method) {
			case "hooks.get":
				// A hook as a server may encode one: no owner, and null or empty
				// for what it does not have.
				return { runId: "wrun_01", resumeContext: { deploymentId: "dpl_1", workflowName: "app.Report", encryptionPublicKey: "", runSpecVersion: 9 }, hookId: "hook_01", token: "tok", metadata: null, isWebhook: false, tokenRetentionUntil: null, claimedFrom: null, specVersion: 9, resumeDedup: false, createdAt: now };
			case "runs.get":
				return { runId: "wrun_01", workflowName: "app.Report", status: "running", input: null, output: null, error: null, errorCode: "", attributes: {}, deploymentId: "dpl_1", specVersion: 9, createdAt: now, updatedAt: now, startedAt: now, completedAt: null };
			default:
				return { runId: "wrun_01", stepId: "step_01", stepName: "app.Send", status: "pending", input: null, output: null, error: null, attempt: 0, createdAt: now, updatedAt: now, startedAt: null, completedAt: null, retryAfter: null, specVersion: 9 };
		}
	});
	const hook = await world.hooks.get("hook_01");
	expect(HookSchema.safeParse(hook).error).toBeUndefined();
	expect(hook).not.toHaveProperty("metadata");
	expect(hook).not.toHaveProperty("claimedFrom");
	const run = await world.runs.get("wrun_01");
	expect(WorkflowRunSchema.safeParse(run).error).toBeUndefined();
	expect(run).not.toHaveProperty("completedAt");
	expect(run).not.toHaveProperty("errorCode");
	const step = await world.steps.get("wrun_01", "step_01");
	expect(StepSchema.safeParse(step).error).toBeUndefined();
	expect(step).not.toHaveProperty("startedAt");
	expect(step).not.toHaveProperty("retryAfter");
});
