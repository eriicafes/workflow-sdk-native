import { decode, encode } from "cbor-x";

const rpcContentType = "application/cbor";

/** The version of the world-remote RPC the client speaks. */
export const RPC_VERSION = 1;

export interface ClientOptions {
	url?: string;
	fetch?: typeof globalThis.fetch;
	headers?: HeadersInit;
}

export interface CallOptions {
	signal?: AbortSignal;
}

export namespace RPC {
	// These are the values the RPC server returns, not @workflow/world SDK
	// entities.
	/** The server's answer to `world.spec`, the handshake. */
	export type Spec = {
		rpcVersion: number;
		/** The spec version of the runs the World creates. */
		specVersion: number;
		/** The World's deployment when the handshake was made. */
		deploymentId: string;
		/** The World's environment, such as `production`, or empty. */
		environment: string;
		/** The Workflow SDK World capabilities the World implements, in the SDK's names. */
		capabilities: unknown;
		features: Features;
	};
	/** The optional parts of the RPC the server serves. */
	export type Features = {
		/** The analytics methods. */
		analytics: boolean;
		/** `analytics.usage.getRun`. */
		usage: boolean;
		/** `runs.setAttributes`. */
		setAttributes: boolean;
		/** `runs.deleteDataMany`. */
		deleteData: boolean;
		/** Run IDs minted by `world.createRunId`, which the SDK's synchronous `createRunId` can't call. */
		regionalRunIds: boolean;
		/** `world.getManifest`. */
		manifest: boolean;
		/** Stream reads at `GET {url}/rpc/streams.read`. */
		streamRead: boolean;
		/** The stream socket at `GET {url}/rpc/streams.writeSession`. */
		streamWriteSession: boolean;
		/** `runs.getMany`. */
		getMany: boolean;
		/** `runs.cancelMany`. */
		cancelMany: boolean;
		/** The event feed at `GET {url}/rpc/events.subscribe`. */
		eventsFeed: boolean;
		/** The furthest ahead in milliseconds the World's queue accepts a message, or zero for no limit. */
		maxQueueDelayMs: number;
	};
	export type Status = "pending" | "running" | "completed" | "failed" | "cancelled";
	export type EventType = string;
	export type Page<T> = {
		data: T[];
		cursor: string;
		hasMore: boolean;
	};
	export type Run = {
		runId: string;
		workflowName: string;
		status: Status;
		input: Uint8Array;
		output: Uint8Array;
		error: Uint8Array;
		errorCode: string;
		attributes: Record<string, string>;
		deploymentId: string;
		encryptionPublicKey?: string;
		specVersion?: number;
		createdAt: Date;
		updatedAt: Date;
		startedAt: Date | null;
		completedAt: Date | null;
		expiredAt?: Date | null;
		executionContext?: Record<string, unknown> | null;
		/** The run's start hook, with its hookId and without its metadata. */
		startHook?: { token: string; hookId: string; tokenRetentionUntil?: Date } | null;
	};
	export type Step = {
		runId: string;
		stepId: string;
		stepName: string;
		status: Status;
		input: Uint8Array;
		output: Uint8Array;
		error: Uint8Array;
		attempt: number;
		createdAt: Date;
		updatedAt: Date;
		startedAt: Date | null;
		completedAt: Date | null;
		retryAfter: Date | null;
		specVersion: number;
	};
	export type Event = {
		runId: string;
		eventId: string;
		eventType: EventType;
		correlationId: string;
		data: Uint8Array;
		createdAt: Date;
		occurredAt: Date | null;
		specVersion: number;
		resumeId: string;
	};
	export type Wait = {
		waitId: string;
		runId: string;
		status: "waiting" | "completed";
		resumeAt: Date | null;
		completedAt: Date | null;
		createdAt: Date;
		updatedAt: Date;
		specVersion: number;
	};
	export type EventResult = {
		event?: Event;
		run?: Run;
		step?: Step;
		hook?: Hook;
		wait?: Wait;
		stepCreated?: boolean;
		allocated?: number;
		events?: Event[];
		hasMore?: boolean;
		lockHandoffs?: LockHandoff[];
		lockTick?: LockTickRef;
	};
	export type LockHandoff = { runId: string; correlationId: string; fencingToken: number; workflowName?: string; deploymentId?: string };
	export type LockTickRef = { id: string; at: Date };
	export type BatchEventResult = {
		status: number;
		error?: string;
		message?: string;
		event?: Event;
		run?: Run;
		step?: Step;
		wait?: Wait;
	};
	export type EventBatchResult = {
		results: BatchEventResult[];
		allocated?: number;
		events?: Event[];
		hasMore?: boolean;
	};
	/** A run's position counters, read before an events.list page. */
	export type EventsSnapshot = { seq: number; seqInBand: number };
	export type EventsPage = Page<Event> & { snapshot: EventsSnapshot };
	export type Hook = {
		runId: string;
		resumeContext: { deploymentId: string; workflowName: string; encryptionPublicKey?: string; runSpecVersion: number; workflowCoreVersion?: string; nodeVersion?: string; traceCarrier?: Record<string, string> };
		specVersion: number;
		hookId: string;
		token: string;
		metadata: Uint8Array | null;
		isWebhook: boolean;
		isSystem?: boolean;
		createdAt: Date;
		tokenRetentionUntil: Date | null;
		claimedFrom: { runId: string; hookId: string; workflowName?: string; deploymentId?: string; runSpecVersion?: number } | null;
		/** On a read by token, what the World enforces of the hook's resumes. */
		resumeCapabilities?: { hookResumeDedupVersion: number } | null;
	};
	/** One item's outcome in a queue.queueBatch answer. */
	export type QueueBatchResult = { messageId: string; error?: string; retryable?: boolean };
	export type StreamInfo = { tailIndex: number; done: boolean };
	export type Empty = Record<string, never>;
	/** One error of a failure's chain. */
	export type ErrorKind = {
		sentinel: string;
		details?: unknown;
	};
	export type Error = {
		code: string;
		message: string;
		sentinel?: string;
		conflictingRunId?: string;
		/** Nanoseconds a throttled failure asks the caller to wait. */
		retryAfter?: number;
		/** The fields of the error the sentinel names. */
		details?: unknown;
		/** The other errors of the failure's chain, after the one sentinel names. */
		also?: ErrorKind[] | null;
	};
	export type Response = {
		output?: unknown;
		error?: Error;
	};

	export type StreamChunk = string | Uint8Array;

	export type StreamInput = {
		runId: string;
		name: string;
	};

	export type StreamWriteSessionInput = StreamInput & {
		writerId: string;
	};

	export type GetStreamChunksInput = StreamInput & {
		cursor?: string;
		// startIndex is the chunk to start at when cursor is empty; a negative
		// value counts back from the end of the stream.
		startIndex?: number;
		limit?: number;
		waitMs?: number;
	};

	export type LockTickResult = {
		lockHandoffs?: LockHandoff[];
		next?: LockTickRef;
	};

	export type StreamChunksResult = {
		data: { index: number; data: Uint8Array }[];
		cursor: string | null;
		hasMore: boolean;
		done: boolean;
		retryAfterMs: number;
	};

	export type WireStreamChunksResult = {
		data: { index: number; data: Uint8Array }[] | null;
		cursor: string;
		hasMore: boolean;
		done: boolean;
		retryAfter?: number;
	};
}

// sdkErrorNames names the sentinels whose Workflow SDK error class the
// runtime checks for, by that class's name.
const sdkErrorNames: Record<string, string> = {
	throttled: "ThrottleError",
	too_early: "TooEarlyError",
	attribute_invalid: "AttributeValidationError",
	run_not_supported: "RunNotSupportedError",
	entity_conflict: "EntityConflictError",
	run_already_exists: "EntityConflictError",
	run_expired: "RunExpiredError",
	stream_expired: "StreamExpiredError",
	run_not_found: "WorkflowRunNotFoundError",
	hook_not_found: "HookNotFoundError",
	hook_conflict: "HookConflictError",
	hook_force_claimed: "HookForceClaimedError",
	in_band_superseded: "InBandSupersededError",
};

// lockRefusalCodes are the sentinels of a lock write the World refused for
// good, which are the Workflow SDK's LOCK_REFUSAL_CODES.
const lockRefusalCodes: ReadonlySet<string> = new Set(["lock-request-mismatch", "lock-acquired-without-lock-created", "lock-not-held", "lock-call-unknown"]);

export class RemoteWorldError extends Error {
	readonly code: string;
	status?: number;
	/** The sentinel error the server reported, such as run_not_found. */
	readonly sentinel?: string;
	/** The other sentinels of the failure's chain. */
	readonly also: string[];
	/** The run holding a hook token, for a hook_conflict failure. */
	readonly conflictingRunId?: string;
	/** Seconds a throttled failure asks the caller to wait, when it says. */
	readonly retryAfter?: number;
	/** The hook token of a hook_conflict, hook_force_claimed or hook_not_found failure. */
	readonly token?: string;
	/** The run and hook that took the token, for a hook_force_claimed failure. */
	readonly claimedByRunId?: string;
	readonly claimedByHookId?: string;
	/** The run's position counters, for an in_band_superseded failure. */
	readonly seq?: number;
	readonly seqInBand?: number;
	/** The run, its status and when its data expired, for a run_expired failure. */
	readonly runId?: string;
	readonly runStatus?: string;
	readonly expiredAt?: Date;
	/** The stream of a stream_expired failure, which also has runId and expiredAt. */
	readonly streamId?: string;
	/** When a waiting lock call asks again, for a too_early lock claim. */
	readonly retryAt?: Date;
	/** The tick that wakes a waiting lock call, for a too_early lock claim. */
	readonly lockTick?: { id: string; at: number };
	/** The slots a refused lock write handed to waiting calls all the same. */
	readonly lockHandoffs?: RPC.LockHandoff[];
	/** The run's and the World's spec versions, for a run_not_supported failure. */
	readonly runSpecVersion?: number;
	readonly worldSpecVersion?: number;

	constructor(code: string, message: string, status?: number, sentinel?: string, conflictingRunId?: string, retryAfter?: number, details?: Record<string, unknown>, also: string[] = []) {
		super(message);
		// A failure the Workflow SDK's runtime acts on is named as its error
		// class, which callers recognize by name (EntityConflictError.is,
		// ThrottleError.is reading retryAfter, and so on). Any other failure
		// of the World is its WorkflowWorldError, which callers read the
		// status of.
		this.name = (sentinel && sdkErrorNames[sentinel]) || (sentinel || status !== undefined ? "WorkflowWorldError" : "RemoteWorldError");
		// A lock write refused for good is read by its Workflow SDK code
		// (LOCK_REFUSAL_CODES), which the sentinel is.
		this.code = sentinel && lockRefusalCodes.has(sentinel) ? sentinel : code;
		this.status = status;
		this.sentinel = sentinel;
		this.also = also;
		this.conflictingRunId = conflictingRunId;
		this.retryAfter = retryAfter;
		// The fields the SDK reads off the error classes above.
		const text = (key: string) => (typeof details?.[key] === "string" && details[key] ? (details[key] as string) : undefined);
		const count = (key: string) => (typeof details?.[key] === "number" ? (details[key] as number) : undefined);
		// A time the server does not have is its zero time, year 1.
		const time = (key: string) => (details?.[key] instanceof Date && (details[key] as Date).getUTCFullYear() > 1 ? (details[key] as Date) : undefined);
		switch (sentinel) {
			case "hook_not_found":
				this.token = text("token");
				break;
			case "run_expired":
				this.runId = text("runId");
				this.runStatus = text("runStatus");
				this.expiredAt = time("expiredAt");
				break;
			case "stream_expired":
				this.runId = text("runId");
				this.streamId = text("streamId");
				this.expiredAt = time("expiredAt");
				break;
			case "run_not_supported":
				this.runSpecVersion = count("runSpecVersion");
				this.worldSpecVersion = count("worldSpecVersion");
				break;
			case "hook_conflict":
				this.token = text("token");
				this.conflictingRunId ??= text("runId");
				break;
			case "hook_force_claimed":
				this.token = text("token");
				this.claimedByRunId = text("runId");
				this.claimedByHookId = text("hookId");
				break;
			case "too_early": {
				this.retryAt = time("retryAt");
				const tick = details?.lockTick as RPC.LockTickRef | undefined;
				if (tick && typeof tick.id === "string" && tick.at instanceof Date) {
					this.lockTick = { id: tick.id, at: tick.at.getTime() };
				}
				const handoffs = details?.lockHandoffs;
				if (Array.isArray(handoffs) && handoffs.length > 0) {
					this.lockHandoffs = handoffs as RPC.LockHandoff[];
				}
				break;
			}
			case "in_band_superseded":
				this.status = 412;
				this.seq = count("seq");
				this.seqInBand = count("seqInBand");
				break;
		}
	}

	/** Reports whether the failure's chain holds sentinel. */
	is(sentinel: string): boolean {
		return this.sentinel === sentinel || this.also.includes(sentinel);
	}
}

// rpcErrorStatus is the HTTP status an RPC error code stands for. The server
// reports every RPC error with status 200 inside the envelope.
const rpcErrorStatus: Record<string, number> = {
	not_found: 404,
	invalid_argument: 400,
	conflict: 409,
	unimplemented: 501,
	resource_exhausted: 429,
	too_early: 425,
	cancelled: 499,
	deadline_exceeded: 504,
};

/** Returns the error an RPC error envelope describes. */
export function remoteError(error: RPC.Error): RemoteWorldError {
	const { code, message, sentinel, conflictingRunId, retryAfter, details, also } = error;
	const seconds = retryAfter ? Math.ceil(Number(retryAfter) / 1e9) : undefined;
	const fields = details && typeof details === "object" && !(details instanceof Uint8Array) ? (fromWire(details) as Record<string, unknown>) : undefined;
	const chain = (also ?? []).map((kind) => kind.sentinel).filter((name) => typeof name === "string" && name !== "");
	return new RemoteWorldError(code, message, rpcErrorStatus[code] ?? 500, sentinel || undefined, conflictingRunId || undefined, seconds, fields, chain);
}

export class RPCClient {
	readonly url: string;
	readonly fetch: typeof globalThis.fetch;
	readonly headers: HeadersInit;

	constructor(options: ClientOptions) {
		const { url, fetch: fetchImplementation = globalThis.fetch, headers = {} } = options;
		if (typeof url !== "string" || url.length === 0) {
			throw new TypeError("world-remote: url is required");
		}
		if (typeof fetchImplementation !== "function") {
			throw new TypeError("world-remote: fetch is required");
		}
		this.url = url.replace(/\/+$/, "");
		this.fetch = fetchImplementation;
		this.headers = headers;
	}

	/** Calls a method. One that takes no input has none. */
	async call<T = never>(method: string, input?: unknown, options: CallOptions = {}): Promise<T> {
		const body = input === undefined ? undefined : new Uint8Array(encode(toWire(input)));
		const headers = new Headers(this.headers);
		headers.set("Content-Type", rpcContentType);
		headers.set("Accept", rpcContentType);
		headers.set("X-Workflow-RPC-Version", String(RPC_VERSION));
		const response = await this.fetch(`${this.url}/rpc/${method}`, {
			method: "POST",
			headers,
			body,
			signal: options.signal,
		});
		const responseBody = new Uint8Array(await response.arrayBuffer());
		if (!response.ok) {
			throw new RemoteWorldError("http_error", `world-remote: RPC request failed with ${response.status}`, response.status);
		}
		let envelope: RPC.Response;
		try {
			envelope = decode(responseBody) as RPC.Response;
		} catch (error) {
			const message = error instanceof Error ? error.message : String(error);
			throw new RemoteWorldError("invalid_response", `world-remote: could not decode RPC response: ${message}`, response.status);
		}
		if (envelope.error) {
			throw remoteError(envelope.error);
		}
		if (envelope.output === undefined) {
			return undefined as T;
		}
		return fromWire(envelope.output) as T;
	}

	/** Returns the URL of a `GET` route, whose input is its query. */
	route(method: string, query: Record<string, string | number>): string {
		const search = new URLSearchParams(Object.entries(query).map(([key, value]) => [key, String(value)]));
		return `${this.url}/rpc/${method}?${search}`;
	}
}

export function toWire(value: unknown): unknown {
	// cbor-x writes an integer of 2^32 or more as a float, which a server
	// decoding into an integer, such as a duration's nanoseconds, refuses, so
	// it is sent as a 64-bit integer.
	if (typeof value === "number" && Number.isInteger(value) && Math.abs(value) >= 2 ** 32) {
		return BigInt(value);
	}
	// cbor-x writes a Date as float seconds, which loses milliseconds that a
	// float cannot hold, so a Date is sent as its exact RFC 3339 text.
	if (value instanceof Date) {
		return value.toISOString();
	}
	if (value == null || value instanceof Uint8Array || value instanceof ArrayBuffer) {
		return value;
	}
	if (Array.isArray(value)) {
		return value.map(toWire);
	}
	if (typeof value !== "object") {
		return value;
	}
	const result: Record<string, unknown> = {};
	for (const [key, item] of Object.entries(value)) {
		result[key] = toWire(item);
	}
	return result;
}

export function fromWire(value: unknown): unknown {
	// cbor-x reads a 64-bit integer as a bigint. One a number holds exactly,
	// such as a duration's nanoseconds, is returned as a number.
	if (typeof value === "bigint") {
		return Number.isSafeInteger(Number(value)) ? Number(value) : value;
	}
	if (value == null || value instanceof Date || value instanceof Uint8Array || value instanceof ArrayBuffer) {
		return value;
	}
	if (Array.isArray(value)) {
		return value.map(fromWire);
	}
	if (typeof value !== "object") {
		return value;
	}
	const result: Record<string, unknown> = {};
	for (const [key, item] of Object.entries(value)) {
		result[key] = fromWire(item);
	}
	return result;
}
