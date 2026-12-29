import type { CreateEventParams, Event, EventResult, PaginatedResponse } from "@workflow/world";
import { decode, Encoder } from "cbor-x";
import { toHook, toRun, toStep, toWait } from "./entities.js";
import { fromWire, RemoteWorldError, type RPC, toWire } from "./rpc.js";
import { page } from "./utils.js";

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

// runCreatedData returns the run_created data the World creates a run from:
// the fields of data it understands.
export function runCreatedData(data: RunCreation): Record<string, unknown> {
	const { startHook } = data;
	return {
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
		...(options.inBand ? { inBand: true, expectedSeqInBand: options.expectedSeqInBand } : {}),
		...(options.resumeId ? { resumeId: options.resumeId } : {}),
		...(options.resumePayloadDigest ? { resumePayloadDigest: options.resumePayloadDigest } : {}),
		...(options.afterStepBody ? { afterStepBody: true } : {}),
		...(options.skipPreload ? { skipPreload: true } : {}),
		...(options.replayDivergenceCount !== undefined ? { replayDivergenceCount: options.replayDivergenceCount } : {}),
		...(options.replayDivergenceEventIds?.length ? { replayDivergenceEventIds: options.replayDivergenceEventIds } : {}),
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
		...(result.allocated !== undefined ? { allocated: result.allocated } : {}),
		// The SDK would read a limit of 0 as a ceiling of zero events.
		...(result.maxEvents ? { maxEvents: result.maxEvents } : {}),
		...(result.events ? { events: result.events.map(withEventData), cursor: null, hasMore: result.hasMore ?? false } : {}),
		...(result.lockHandoffs?.length ? { lockHandoffs: result.lockHandoffs } : {}),
		...(result.lockTick ? { lockTick: { id: result.lockTick.id, at: result.lockTick.at.getTime() } } : {}),
	} as EventResult;
}

// encodeEventData encodes event data in its own CBOR, as the World stores it:
// payloads as byte strings and times as tag 1 times.
export function encodeEventData(value: unknown): Uint8Array {
	return value === undefined ? new Uint8Array() : new Uint8Array(encoder.encode(dataToWire(value)));
}

const encoder = new Encoder({ useRecords: false, tagUint8Array: false });

// dataToWire converts event data as toWire does, except that it keeps Dates,
// which cbor-x writes as tag 1 times, and leaves undefined members out.
function dataToWire(value: unknown): unknown {
	if (value instanceof Date) {
		return value;
	}
	if (value === null || typeof value !== "object" || value instanceof Uint8Array) {
		return toWire(value);
	}
	if (Array.isArray(value)) {
		return value.map(dataToWire);
	}
	return Object.fromEntries(
		Object.entries(value)
			.filter(([, item]) => item !== undefined)
			.map(([key, item]) => [key, dataToWire(item)]),
	);
}

export function withEventDataPage(events: PaginatedResponse<RPC.Event>): PaginatedResponse<Event> {
	return { ...events, data: page(events).data.map(withEventData) };
}

// withEventData exposes an event's stored data as the eventData object the
// Workflow SDK reads. An event about the run itself has no correlation ID.
export function withEventData(event: RPC.Event): Event {
	const { data, occurredAt, resumeId, correlationId, ...fields } = event;
	const rest = { ...fields, ...(correlationId ? { correlationId } : {}), ...(occurredAt ? { occurredAt } : {}), ...(resumeId ? { resumeId } : {}) };
	const eventData = decodeEventData(data);
	return (eventData === undefined ? rest : { ...rest, eventData }) as Event;
}

// decodeEventData decodes stored event data. Empty or undecodable bytes are
// undefined, and the empty input of a run or step whose input was left out is
// dropped.
function decodeEventData(data: Uint8Array | null | undefined): unknown {
	if (!data || data.byteLength === 0) {
		return undefined;
	}
	let value: unknown;
	try {
		value = fromWire(decode(data));
	} catch {
		return undefined;
	}
	const input = (value as { input?: unknown } | null)?.input;
	if (input instanceof Uint8Array && input.byteLength === 0) {
		const { input: _, ...rest } = value as Record<string, unknown>;
		return rest;
	}
	return value;
}

// The code of the Workflow SDK's WorkflowWorldError for a start hook
// candidate answered while admission is switched off.
const START_HOOK_ADMISSION_DISABLED_CODE = "START_HOOK_ADMISSION_DISABLED";

// startHookConflict returns a refused start hook as the Workflow SDK's
// HookConflictError, which start() recognizes by its name, naming the run that
// holds the token. A candidate answered while admission is switched off is its
// WorkflowWorldError with the reason "disabled", which start() does not take
// as the candidate's outcome. Other errors are returned as they are.
export function startHookConflict(error: unknown, token: string): unknown {
	if (error instanceof RemoteWorldError && error.sentinel === "start_hook_disabled") {
		return Object.assign(new Error(error.message), { name: "WorkflowWorldError", code: START_HOOK_ADMISSION_DISABLED_CODE, status: 400, reason: "disabled", cause: error });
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
