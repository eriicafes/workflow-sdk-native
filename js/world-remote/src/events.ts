import type { CreateEventParams, Event, EventResult, PaginatedResponse } from "@workflow/world";
import { START_HOOK_ADMISSION_REJECTED_CODE } from "@workflow/world";
import { toHook, toRun, toStep, toWait } from "./entities.js";
import { RemoteWorldError, type RPC } from "./rpc.js";
import { base64Decode, base64Encode, page } from "./utils.js";

// RunCreation is what creates a run: the data of a run_created event, and the
// runInput of the run's first queue message.
export type RunCreation = {
	workflowName: string;
	input?: unknown;
	attributes?: Record<string, string>;
	allowReservedAttributes?: boolean;
	deploymentId?: string;
	encryptionPublicKey?: string;
	executionContext?: Record<string, unknown>;
	startHook?: { token: string; tokenRetentionUntil?: Date; metadata?: unknown };
};

// runCreation returns the World's input for creating the run runId from
// data. The run_created write and the run's first message both send it, so the
// message's delivery creates the same run when run_created never landed.
export function runCreation(runId: string, data: RunCreation): Record<string, unknown> {
	const { startHook } = data;
	return {
		runId,
		workflowName: data.workflowName,
		input: data.input,
		...(data.attributes ? { attributes: data.attributes } : {}),
		...(data.allowReservedAttributes ? { allowReservedAttributes: true } : {}),
		...(data.deploymentId ? { deploymentId: data.deploymentId } : {}),
		...(data.encryptionPublicKey ? { encryptionPublicKey: data.encryptionPublicKey } : {}),
		...(data.executionContext ? { executionContext: data.executionContext } : {}),
		...(startHook ? { startHook: { token: startHook.token, tokenRetentionUntil: startHook.tokenRetentionUntil, metadata: startHook.metadata } } : {}),
	};
}

// createOptions keeps the create parameters the World understands. Its
// in-band fence is the writer's expected in-band count.
export function createOptions(options: CreateEventParams | undefined): Record<string, unknown> | undefined {
	if (!options) {
		return undefined;
	}
	return {
		...(options.eventCount !== undefined ? { eventCount: options.eventCount } : {}),
		...(options.sinceCursor ? { sinceCursor: options.sinceCursor } : {}),
		...(options.resolveData ? { resolveData: options.resolveData } : {}),
		...(options.inBand && options.expectedSeqInBand !== undefined ? { inBandCount: options.expectedSeqInBand } : {}),
		...(options.resumeId ? { resumeId: options.resumeId } : {}),
		...(options.resumePayloadDigest ? { resumePayloadDigest: options.resumePayloadDigest } : {}),
		...(options.afterStepBody ? { afterStepBody: true } : {}),
		// The SDK passes the step's creation time as epoch milliseconds.
		...(typeof options.stepCreatedAt === "number" && Number.isFinite(options.stepCreatedAt) ? { stepCreatedAt: new Date(options.stepCreatedAt) } : {}),
	};
}

// toEventResult shapes an RPC event result as the Workflow SDK's EventResult.
export function toEventResult(result: RPC.EventResult): EventResult {
	return {
		// A run_started of a running run appends no event.
		...(result.event ? { event: withEventData(result.event) } : {}),
		...(result.run ? { run: toRun(result.run) } : {}),
		...(result.step ? { step: toStep(result.step) } : {}),
		...(result.hook ? { hook: toHook(result.hook) } : {}),
		...(result.wait ? { wait: toWait(result.wait) } : {}),
		...(result.stepCreated ? { stepCreated: true } : {}),
		allocated: result.allocated,
		...(result.events ? { events: result.events.map(withEventData), cursor: null, hasMore: result.hasMore ?? false } : {}),
		...(result.lockHandoffs?.length ? { lockHandoffs: result.lockHandoffs } : {}),
		...(result.lockTick ? { lockTick: { id: result.lockTick.id, at: result.lockTick.at.getTime() } } : {}),
	} as EventResult;
}

// jsonEncoded encodes event data as the JSON the World stores, with bytes as
// base64 strings.
export function jsonEncoded(value: unknown): Uint8Array {
	if (value === undefined) {
		return new Uint8Array();
	}
	// The replacer reads the holder's original value, because a Buffer's
	// toJSON has already run on item.
	const text = JSON.stringify(value, function (this: Record<string, unknown>, key, item) {
		const original = this[key];
		return original instanceof Uint8Array ? base64Encode(original) : item;
	});
	return new TextEncoder().encode(text);
}

export function withEventDataPage(events: PaginatedResponse<RPC.Event>): PaginatedResponse<Event> {
	return { ...events, data: page(events).data.map(withEventData) };
}

// payloadFields are the eventData fields that hold payloads, in the Workflow
// SDK's serialized form. The World stores event data as JSON, with
// payload bytes as base64 strings.
const payloadFields = ["input", "output", "result", "error", "payload", "metadata"];

// withEventData exposes an event's stored data as the eventData object the
// Workflow SDK reads: its payloads as bytes and its times as Dates. An event
// about the run itself has no correlation ID.
export function withEventData(event: RPC.Event): Event {
	const { data, occurredAt, resumeId, correlationId, ...fields } = event;
	const rest = { ...fields, ...(correlationId ? { correlationId } : {}), ...(occurredAt ? { occurredAt } : {}), ...(resumeId ? { resumeId } : {}) };
	const eventData = decodeData(data);
	if (eventData === undefined) {
		return rest as Event;
	}
	if (eventData && typeof eventData === "object" && !Array.isArray(eventData)) {
		const fields = eventData as Record<string, unknown>;
		for (const field of payloadFields) {
			if (typeof fields[field] === "string") {
				fields[field] = decodePayload(fields[field] as string);
			}
		}
		reviveDates(fields);
		// A run's start hook is recorded in its creation.
		const startHook = fields.startHook;
		if (startHook && typeof startHook === "object") {
			reviveDates(startHook as Record<string, unknown>);
		}
	}
	return { ...rest, eventData } as Event;
}

// decodeData decodes stored event data, the JSON the World writes.
// Empty or undecodable bytes are undefined.
function decodeData(data: Uint8Array | null | undefined): unknown {
	if (!data || data.byteLength === 0) {
		return undefined;
	}
	try {
		return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(data));
	} catch {
		return undefined;
	}
}

// decodePayload returns a payload's base64 text as bytes, or the text as it
// is when it is not base64.
function decodePayload(text: string): Uint8Array | string {
	try {
		return base64Decode(text);
	} catch {
		return text;
	}
}

// dateFields are the eventData fields that hold times, which the World
// stores as RFC 3339 strings.
const dateFields = ["resumeAt", "retryAfter", "tokenRetentionUntil"];

// reviveDates replaces the times among fields with Dates.
function reviveDates(fields: Record<string, unknown>): void {
	for (const field of dateFields) {
		const value = fields[field];
		if (typeof value === "string" && !Number.isNaN(Date.parse(value))) {
			fields[field] = new Date(value);
		}
	}
}

// The code of the Workflow SDK's WorkflowWorldError for a start hook
// candidate answered while admission is switched off.
const START_HOOK_ADMISSION_DISABLED_CODE = "START_HOOK_ADMISSION_DISABLED";

// startHookConflict returns a refused start hook as the Workflow SDK's
// HookConflictError, which start() recognizes by its name, naming the run that
// holds the token, and a rejected candidate as its WorkflowWorldError with
// code START_HOOK_ADMISSION_REJECTED, and a candidate answered while admission
// is switched off as its WorkflowWorldError with code
// START_HOOK_ADMISSION_DISABLED, which start() does not take as the
// candidate's outcome. Other errors are returned as they are.
export function startHookConflict(error: unknown, token: string): unknown {
	if (error instanceof RemoteWorldError && error.sentinel === "start_hook_disabled") {
		return Object.assign(new Error(error.message), { name: "WorkflowWorldError", code: START_HOOK_ADMISSION_DISABLED_CODE, status: 400, reason: "disabled", cause: error });
	}
	if (error instanceof RemoteWorldError && error.sentinel === "start_hook_rejected") {
		// A candidate the World will never admit is the SDK's
		// WorkflowWorldError with code START_HOOK_ADMISSION_REJECTED.
		return Object.assign(new Error(error.message), { name: "WorkflowWorldError", code: START_HOOK_ADMISSION_REJECTED_CODE, cause: error });
	}
	if (!(error instanceof RemoteWorldError) || error.sentinel !== "hook_conflict" || !error.conflictingRunId) {
		return error;
	}
	return Object.assign(new Error(`No run was created: workflow run "${error.conflictingRunId}" already owns this hook token`), {
		name: "HookConflictError",
		token,
		conflictingRunId: error.conflictingRunId,
		cause: error,
	});
}
