import type {
	AnalyticsAttributeKey,
	AnalyticsEvent,
	AnalyticsHook,
	AnalyticsRun,
	AnalyticsStep,
	AnalyticsWait,
	BulkCancelWorkflowRunsRequest,
	BulkCancelWorkflowRunsResult,
	CreateEventParams,
	CreateEventRequest,
	DeleteRunsDataResult,
	Event,
	EventBatchResult,
	EventResult,
	EventsSubscribeOptions,
	GetWorkflowRunParams,
	ListWorkflowRunStepsParams,
	ListWorkflowRunsParams,
	MessageId,
	PaginatedResponse,
	RunCreatedEventRequest,
	RunUsage,
	RunUsageAggregates,
	Step,
	StepWithoutData,
	WaitForTerminalRunStatusParams,
	WorkflowRun,
	WorkflowRunWithoutData,
	World,
} from "@workflow/world";
import { buildRunUsage, parseWorldCapabilities, USAGE_READ_FAILED, USAGE_UNAVAILABLE } from "@workflow/world";
import { toHook, toRun, toStep, toWait } from "./entities.js";
import { createOptions, jsonEncoded, runCreatedData, startHookConflict, toEventResult, withEventData, withEventDataPage } from "./events.js";
import { subscribeEvents } from "./events-feed.js";
import { bearerAuthorizer, queueHandler, queueItem } from "./queue.js";
import { RemoteWorldError, RPCClient, type RPC } from "./rpc.js";
import { createReadableStream, getStreamChunks, readStream } from "./stream-reader.js";
import { RemoteStreamWriteSession } from "./stream-socket.js";
import { bytes, durationNanoseconds, environment, page } from "./utils.js";

// terminalWaitMs is how long one runs.waitForTerminalStatus request waits.
const terminalWaitMs = 10_000;
const terminalStatuses = new Set<RPC.Status>(["completed", "failed", "cancelled"]);

export type { World } from "@workflow/world";
export { RemoteWorldError, RPC_VERSION } from "./rpc.js";
export type { RPC } from "./rpc.js";
export { RemoteStreamWriteSession } from "./stream-socket.js";

export interface RemoteWorldOptions {
	/**
	 * The server's base URL, whose path is where the server mounts World
	 * Remote. Defaults to `WORKFLOW_REMOTE_URL`.
	 */
	url?: string;
	/**
	 * Sent as a bearer token with every RPC, stream read and stream socket
	 * request, and required on deliveries to the queue handler unless
	 * `authorizeDelivery` decides instead. Defaults to
	 * `WORKFLOW_REMOTE_TOKEN`. An `Authorization` header in `headers` takes
	 * precedence on requests.
	 */
	token?: string;
	/**
	 * The app's deployment, such as its image tag or commit, which the runs it
	 * starts are pinned to. A server whose World has deployment affinity sends
	 * their deliveries to this deployment's flow route. Defaults to
	 * `WORKFLOW_REMOTE_DEPLOYMENT_ID`, and without either, the World reports
	 * the server's deployment.
	 */
	deploymentId?: string;
	/**
	 * Decides whether a delivery to the app's flow route comes from the
	 * server, such as by a signature or the caller's address, in place of the
	 * token. A delivery it refuses is answered with 401. Without it or a
	 * token, every delivery is refused.
	 */
	authorizeDelivery?: (request: Request) => boolean | Promise<boolean>;
	fetch?: typeof globalThis.fetch;
	headers?: HeadersInit;
}

/** An app's workflows and steps in the Workflow SDK's manifest shape. */
export type Manifest = {
	version: string;
	workflows: Record<string, Record<string, { workflowId: string; graph: { nodes: unknown[]; edges: unknown[] } }>>;
	steps: Record<string, Record<string, { stepId: string }>>;
};

/** A run's usage, read with `analytics.usage.getRun`. */
type Usage = { getRun(runId: string): Promise<RunUsage> };

/**
 * Creates a World that calls the World a server serves over the world-remote
 * RPC, after the `world.spec` handshake. `url` is the server's base URL, for
 * example `https://workflows.example.com/v1/workflow`.
 */
export async function createWorld(options: RemoteWorldOptions = {}): Promise<RemoteWorld> {
	const {
		token = environment("WORKFLOW_REMOTE_TOKEN"),
		url = environment("WORKFLOW_REMOTE_URL"),
		deploymentId = environment("WORKFLOW_REMOTE_DEPLOYMENT_ID"),
		authorizeDelivery = bearerAuthorizer(token),
		...rest
	} = options;
	const headers = new Headers(options.headers);
	if (token && !headers.has("Authorization")) {
		headers.set("Authorization", `Bearer ${token}`);
	}
	const client = new RPCClient({ ...rest, url, headers });
	const spec = await client.call<Partial<RPC.Spec> | null>("world.spec");
	return new RemoteWorld(client, normalizeSpec(spec), { authorizeDelivery, deploymentId });
}

export class RemoteWorld implements World {
	/** The server's handshake: its RPC version, capabilities and features. */
	readonly _spec: RPC.Spec;
	/**
	 * The spec version of the runs the World creates, which start() stamps on
	 * a new run and its first message.
	 */
	readonly specVersion: number;
	readonly capabilities: NonNullable<World["capabilities"]>;
	readonly runs: World["runs"];
	readonly steps: World["steps"];
	readonly events: World["events"];
	readonly hooks: World["hooks"];
	readonly queue: World["queue"];
	readonly queueBatch: NonNullable<World["queueBatch"]>;
	/** The lock tick method, on a World that declares `lockTicks`. */
	readonly locks?: World["locks"];
	/**
	 * Reports a queue failure that means the deployment a message was
	 * addressed to cannot receive it, so the SDK stops retrying the send.
	 */
	readonly isDeploymentUnavailableError: NonNullable<World["isDeploymentUnavailableError"]> = (error) =>
		error instanceof RemoteWorldError && error.sentinel === "deployment_unavailable";
	/**
	 * The World's newest deployment, which start() pins a run to for
	 * `deploymentId: "latest"`. Only a World with deployment affinity has it.
	 */
	readonly resolveLatestDeploymentId?: World["resolveLatestDeploymentId"];
	/** The environment of the server's World, when it has one. */
	readonly getEnvironment?: World["getEnvironment"];
	readonly streams: World["streams"];
	readonly analytics?: World["analytics"];
	/** A run's usage, under the name readers of a World without analytics use. */
	readonly experimental_usage?: Usage;
	/** Reads the app's manifest. Only a server that serves one has it. */
	readonly getManifest?: () => Promise<Manifest>;
	/**
	 * The app's deployment, which runs started through this World are pinned
	 * to. Without the `deploymentId` option it is the deployment of the World
	 * behind the server, read on every call, since the server can be
	 * redeployed while this World is in use.
	 */
	readonly getDeploymentId: World["getDeploymentId"];
	/**
	 * The server's World authenticates the deliveries it sends to the app's
	 * flow route, with the World's bearer token by default, which the queue
	 * handler checks, so the SDK runtime does not check them itself.
	 */
	readonly queueAuthMode = "skip" as const;
	/**
	 * Returns the handler of the app's flow route for deliveries the server's
	 * World sends, in the Workflow SDK's local queue format: the message as
	 * JSON, with its queue name, message ID, attempt, delivery count and
	 * creation time in x-vqs-* headers. It answers {timeoutSeconds} when
	 * `handler` asks for the message again, and {ok: true} when the message is
	 * done. A delivery without the World's token, or that `authorizeDelivery`
	 * refuses, is refused with 401, and a handler that throws fails it with
	 * 500, which the World retries.
	 */
	readonly createQueueHandler: World["createQueueHandler"];
	/**
	 * The key of a run's payloads, which the server's World resolves, or
	 * undefined when they are not encrypted. Payloads are in the Workflow
	 * SDK's format, so the SDK's tools decrypt and hydrate them with it.
	 */
	readonly getEncryptionKeyForRun: NonNullable<World["getEncryptionKeyForRun"]>;

	constructor(
		client: RPCClient,
		spec: RPC.Spec,
		options: { authorizeDelivery?: (request: Request) => boolean | Promise<boolean>; deploymentId?: string } = {},
	) {
		const { features, specVersion } = spec;
		this._spec = spec;
		this.specVersion = specVersion;
		this.capabilities = parseWorldCapabilities(spec.capabilities) ?? {};
		const authorize = options.authorizeDelivery ?? bearerAuthorizer(undefined);
		this.createQueueHandler = (prefix, handler) => queueHandler(prefix, handler, authorize);
		const { deploymentId } = options;
		this.getDeploymentId = deploymentId
			? () => Promise.resolve(deploymentId)
			: () => client.call<string>("world.getDeploymentId");
		this.getEncryptionKeyForRun = (async (run: string | WorkflowRun, context?: Record<string, unknown>) => {
			const runId = typeof run === "string" ? run : run.runId;
			const deploymentId = typeof run === "string" ? context?.deploymentId : run.deploymentId;
			const key = await client.call<Uint8Array | null>("runs.getEncryptionKey", {
				runId,
				deploymentId: typeof deploymentId === "string" ? deploymentId : "",
			});
			return key ?? undefined;
		}) as NonNullable<World["getEncryptionKeyForRun"]>;
		this.runs = RemoteWorld.createRuns(client, features);
		this.steps = RemoteWorld.createSteps(client);
		this.events = RemoteWorld.createEvents(client, features);
		this.hooks = RemoteWorld.createHooks(client);
		this.queue = (queueName, message, opts) => client.call<{ messageId: MessageId | null }>("queue.queue", { queueName, ...queueItem(message, opts) });
		this.queueBatch = RemoteWorld.createQueueBatch(client);
		if (this.capabilities.lockTicks) {
			this.locks = RemoteWorld.createLocks(client);
		}
		if (this.capabilities.deploymentAffinity) {
			this.resolveLatestDeploymentId = () => client.call<string>("world.resolveLatestDeploymentId");
		}
		if (spec.environment) {
			this.getEnvironment = () => spec.environment;
		}
		this.streams = RemoteWorld.createStreams(client, features);
		const usage = features.usage ? RemoteWorld.createUsage(client) : undefined;
		if (features.analytics) {
			this.analytics = RemoteWorld.createAnalytics(client, usage);
		}
		if (usage) {
			this.experimental_usage = usage;
		}
		if (features.manifest) {
			this.getManifest = () => client.call<Manifest>("world.getManifest");
		}
	}

	private static createRuns(client: RPCClient, features: RPC.Features): World["runs"] {
		function get(runId: string, params: { resolveData: "none" }): Promise<WorkflowRunWithoutData>;
		function get(runId: string, params?: { resolveData?: "all" }): Promise<WorkflowRun>;
		function get(runId: string, params?: { resolveData?: "all" | "none" }): Promise<WorkflowRun | WorkflowRunWithoutData> {
			return client.call<RPC.Run>("runs.get", { runId, ...params }).then(toRun);
		}
		function list(input: { resolveData: "none" }): Promise<PaginatedResponse<WorkflowRunWithoutData>>;
		function list(input?: { resolveData?: "all" }): Promise<PaginatedResponse<WorkflowRun>>;
		function list(input: ListWorkflowRunsParams = {}): Promise<PaginatedResponse<WorkflowRun | WorkflowRunWithoutData>> {
			const normalized = {
				...input,
				...("status" in input && input.status !== undefined ? { status: Array.isArray(input.status) ? input.status : [input.status] } : {}),
			};
			return client.call<PaginatedResponse<RPC.Run>>("runs.list", normalized).then((result) => ({ ...result, data: page(result).data.map(toRun) }));
		}
		function waitForTerminalStatus(runId: string, params: WaitForTerminalRunStatusParams & { resolveData: "none" }): Promise<WorkflowRunWithoutData>;
		function waitForTerminalStatus(runId: string, params?: WaitForTerminalRunStatusParams & { resolveData?: "all" }): Promise<WorkflowRun>;
		function waitForTerminalStatus(runId: string, params?: WaitForTerminalRunStatusParams): Promise<WorkflowRun | WorkflowRunWithoutData>;
		async function waitForTerminalStatus(runId: string, params: WaitForTerminalRunStatusParams = {}): Promise<WorkflowRun | WorkflowRunWithoutData> {
			const { timeoutMs, signal, ...input } = params;
			// The server waits at most a bounded time per request, so the wait
			// repeats until the run finishes or timeoutMs elapses. Without
			// timeoutMs it waits until the run finishes or signal aborts.
			durationNanoseconds(timeoutMs);
			const deadline = timeoutMs == null ? Infinity : Date.now() + timeoutMs;
			while (true) {
				const wait = Math.max(0, Math.min(terminalWaitMs, deadline - Date.now()));
				const run = await client.call<RPC.Run>("runs.waitForTerminalStatus", { runId, ...input, timeout: durationNanoseconds(wait) }, { signal });
				if (terminalStatuses.has(run.status) || Date.now() >= deadline) {
					return toRun(run);
				}
			}
		}
		function getMany(ids: readonly string[], params: GetWorkflowRunParams & { resolveData: "none" }): Promise<(WorkflowRunWithoutData | null)[]>;
		function getMany(ids: readonly string[], params?: GetWorkflowRunParams & { resolveData?: "all" }): Promise<(WorkflowRun | null)[]>;
		function getMany(ids: readonly string[], params?: GetWorkflowRunParams): Promise<(WorkflowRun | WorkflowRunWithoutData | null)[]>;
		async function getMany(ids: readonly string[], params?: GetWorkflowRunParams): Promise<(WorkflowRun | WorkflowRunWithoutData | null)[]> {
			const runs = await client.call<(RPC.Run | null)[] | null>("runs.getMany", { runIds: ids, ...params });
			return (runs ?? []).map((run) => (run ? toRun(run) : null));
		}
		return {
			get,
			list,
			waitForTerminalStatus,
			// Without them, the SDK reads each run with get and cancels each
			// run on its own.
			...(features.getMany ? { getMany } : {}),
			...(features.cancelMany
				? {
						cancelMany: (request: BulkCancelWorkflowRunsRequest) => client.call<BulkCancelWorkflowRunsResult>("runs.cancelMany", request),
					}
				: {}),
			...(features.setAttributes
				? {
						experimentalSetAttributes: async (runId, changes, options) => {
							await client.call<RPC.Empty>("runs.setAttributes", { runId, changes, ...(options?.allowReservedAttributes ? { allowReservedAttributes: true } : {}) });
							const run = await client.call<Pick<RPC.Run, "attributes">>("runs.get", { runId, resolveData: "none" });
							return { attributes: run.attributes };
						},
					}
				: {}),
			...(features.deleteData
				? {
						deleteDataMany: (request) => client.call<DeleteRunsDataResult>("runs.deleteDataMany", request),
					}
				: {}),
		};
	}

	private static createSteps(client: RPCClient): World["steps"] {
		function get(runId: string, stepId: string, params: { resolveData: "none" }): Promise<StepWithoutData>;
		function get(runId: string, stepId: string, params?: { resolveData?: "all" }): Promise<Step>;
		function get(runId: string, stepId: string, params?: { resolveData?: "all" | "none" }): Promise<Step | StepWithoutData> {
			return client.call<RPC.Step>("steps.get", { runId, stepId, ...params }).then(toStep);
		}
		function list(input: ListWorkflowRunStepsParams & { resolveData: "none" }): Promise<PaginatedResponse<StepWithoutData>>;
		function list(input: ListWorkflowRunStepsParams & { resolveData?: "all" }): Promise<PaginatedResponse<Step>>;
		function list(input: ListWorkflowRunStepsParams): Promise<PaginatedResponse<Step | StepWithoutData>>;
		function list(input: ListWorkflowRunStepsParams): Promise<PaginatedResponse<Step | StepWithoutData>> {
			return client.call<PaginatedResponse<RPC.Step>>("steps.list", input).then((result) => ({ ...result, data: page(result).data.map(toStep) }));
		}
		return {
			get,
			list,
		};
	}

	private static createEvents(client: RPCClient, features: RPC.Features): World["events"] {
		return {
			// The SDK's runtime polls the run's log without a feed.
			...(features.eventsFeed
				? {
						subscribe: (runId: string, afterSlot: number, onEvent: (event: Event) => void, options?: EventsSubscribeOptions) =>
							subscribeEvents(client, runId, afterSlot, onEvent, options?.onError),
					}
				: {}),
			create: (runId: string | null, event: RunCreatedEventRequest | CreateEventRequest, options?: CreateEventParams) => {
				if (event.eventType === "run_created") {
					const { startHook } = event.eventData;
					// An empty run ID asks the server to generate one.
					const request = {
						runId: runId ?? "",
						event: {
							eventType: "run_created",
							correlationId: "",
							data: jsonEncoded(runCreatedData(event.eventData)),
							...(event.specVersion !== undefined ? { specVersion: event.specVersion } : {}),
						},
					};
					return client.call<RPC.EventResult>("events.create", request).then(
						(result) => {
							const created = toEventResult(result);
							// The run echoes its start hook, as world-vercel's does,
							// which is how start() knows the World created it.
							if (startHook && created.run && !created.run.startHook && runId) {
								created.run = { ...created.run, startHook: { ...startHook, hookId: `hook_${runId.slice("wrun_".length)}` } } as typeof created.run;
							}
							return created;
						},
						(error: unknown) => {
							throw startHook ? startHookConflict(error, startHook.token) : error;
						},
					) as Promise<EventResult<"run_created">>;
				}
				return client
					.call<RPC.EventResult>("events.create", {
						runId,
						event: {
							eventType: event.eventType,
							correlationId: event.correlationId ?? "",
							data: jsonEncoded(event.eventData),
							...(event.specVersion !== undefined ? { specVersion: event.specVersion } : {}),
							...(options?.inBand && options.occurredAt ? { occurredAt: options.occurredAt } : {}),
							...(options?.inBand && options.consumedThrough !== undefined ? { consumedThrough: options.consumedThrough } : {}),
						},
						options: createOptions(options),
					})
					.then(toEventResult, (error: unknown) => {
						// A first flow's run_started that creates its run is
						// refused like the run_created it stands for.
						const startHook = event.eventType === "run_started" ? (event.eventData as { startHook?: { token: string } } | undefined)?.startHook : undefined;
						throw startHook ? startHookConflict(error, startHook.token) : error;
					});
			},
			createBatch: async (runId, events, options) => {
				const result = await client.call<RPC.EventBatchResult>("events.createBatch", {
					runId,
					events: events.map(({ event, occurredAt, consumedThrough }) => ({
						eventType: event.eventType,
						correlationId: event.correlationId ?? "",
						data: jsonEncoded(event.eventData),
						...(event.specVersion !== undefined ? { specVersion: event.specVersion } : {}),
						...(occurredAt ? { occurredAt } : {}),
						...(options?.inBand && consumedThrough !== undefined ? { consumedThrough } : {}),
					})),
					...(options?.inBand ? { inBand: true, expectedSeqInBand: options.expectedSeqInBand } : {}),
					...(options?.eventCount !== undefined ? { eventCount: options.eventCount } : {}),
				});
				return {
					results: (result.results ?? []).map((item) =>
						item.status === 200 && item.event
							? { status: 200 as const, event: withEventData(item.event), run: item.run && toRun(item.run), step: item.step && toStep(item.step), ...(item.wait ? { wait: toWait(item.wait) } : {}) }
							: { status: item.status, error: item.error ?? "internal", message: item.message ?? "" },
					),
					...(result.allocated !== undefined ? { allocated: result.allocated } : {}),
					...(result.events ? { events: result.events.map(withEventData), hasMore: result.hasMore ?? false } : {}),
				} as EventBatchResult;
			},
			get: async (runId, eventId, params) => withEventData(await client.call<RPC.Event>("events.get", { runId, eventId, ...params })),
			list: async (input) => {
				// The caller's signal aborts the request and is not part of it.
				const { signal, ...request } = input;
				const result = await client.call<RPC.EventsPage>("events.list", request, { signal });
				const { snapshot, maxEvents, ...rest } = result as RPC.EventsPage & { maxEvents?: number };
				// The server reports no limit as 0, which the SDK would read as
				// a ceiling of zero events.
				return { ...withEventDataPage(rest), snapshot, ...(maxEvents ? { maxEvents } : {}) };
			},
			listByCorrelationId: async (input) => withEventDataPage(await client.call<PaginatedResponse<RPC.Event>>("events.listByCorrelationId", input)),
		};
	}

	private static createHooks(client: RPCClient): World["hooks"] {
		return {
			get: (hookId, params) => client.call<RPC.Hook>("hooks.get", { hookId, ...params }).then(toHook),
			getByToken: (token, params) => client.call<RPC.Hook>("hooks.getByToken", { token, ...params }).then(toHook),
			list: (input) => client.call<PaginatedResponse<RPC.Hook>>("hooks.list", input).then((result) => ({ ...result, data: page(result).data.map(toHook) })),
		};
	}

	private static createLocks(client: RPCClient): NonNullable<World["locks"]> {
		return {
			tick: async (params) => {
				const result = await client.call<RPC.LockTickResult>("locks.tick", params);
				return {
					lockHandoffs: result.lockHandoffs ?? [],
					...(result.next ? { next: { at: result.next.at.getTime() } } : {}),
				};
			},
		};
	}

	private static createQueueBatch(client: RPCClient): NonNullable<World["queueBatch"]> {
		return async (queueName, messages) => {
			// The World answers for each message: its ID, or the error it was
			// refused with and whether sending the batch again may store it.
			// A failure that leaves no message's outcome known fails the
			// request. A message stored without an ID has an empty one.
			const results =
				(await client.call<RPC.QueueBatchResult[] | null>("queue.queueBatch", {
					queueName,
					items: messages.map(({ message, opts }) => queueItem(message, opts)),
				})) ?? [];
			if (results.length !== messages.length) {
				throw new RemoteWorldError("invalid_response", `world-remote: queueBatch answered ${results.length} results for ${messages.length} messages`);
			}
			return results.map((result) =>
				result.error !== undefined && result.error !== ""
					? { messageId: null, error: result.error, retryable: result.retryable === true }
					: { messageId: result.messageId ? (result.messageId as MessageId) : null },
			);
		};
	}

	private static createStreams(client: RPCClient, features: RPC.Features): World["streams"] {
		return {
			// Without a session the SDK writes with the methods below.
			...(features.streamWriteSession
				? { createWriteSession: (runId, name, options) => new RemoteStreamWriteSession(client, { runId, name, writerId: options.writerId }) }
				: {}),
			write: async (runId, name, chunk) => {
				await client.call<RPC.Empty>("streams.write", { runId, name, chunk: bytes(chunk) });
			},
			writeMulti: async (runId, name, chunks) => {
				await client.call<RPC.Empty>("streams.writeMulti", { runId, name, chunks: chunks.map(bytes) });
			},
			close: async (runId, name) => {
				await client.call<RPC.Empty>("streams.close", { runId, name });
			},
			get: async (runId, name, startIndex = 0) =>
				features.streamRead ? readStream(client, { runId, name, startIndex }) : createReadableStream(client, { runId, name, startIndex }),
			list: async (runId) => (await client.call<string[] | null>("streams.list", { runId })) ?? [],
			getChunks: async (runId, name, options = {}) => {
				const result = await getStreamChunks(client, { runId, name, ...options });
				return {
					data: result.data,
					// The SDK ends pagination with a null cursor once no more
					// chunks are available.
					cursor: result.hasMore ? result.cursor : null,
					hasMore: result.hasMore,
					done: result.done,
				};
			},
			getInfo: async (runId, name) => {
				const result = await client.call<RPC.StreamInfo>("streams.getInfo", { runId, name });
				return { tailIndex: result.tailIndex, done: result.done };
			},
		};
	}

	private static createUsage(client: RPCClient): Usage {
		return {
			getRun: async (runId) => {
				let aggregates: RunUsageAggregates;
				try {
					aggregates = await client.call<RunUsageAggregates>("analytics.usage.getRun", { runId });
				} catch (error) {
					throw usageError(error);
				}
				return buildRunUsage({
					...aggregates,
					eventGroups: aggregates.eventGroups ?? [],
					stepGroups: aggregates.stepGroups ?? [],
					...(aggregates.hookGroups ? { hookGroups: aggregates.hookGroups } : {}),
				});
			},
		};
	}

	private static createAnalytics(client: RPCClient, usage: Usage | undefined): World["analytics"] {
		return {
			runs: {
				get: (runId) => client.call<AnalyticsRun>("analytics.runs.get", { runId }),
				list: (input = {}) =>
					client
						.call<PaginatedResponse<AnalyticsRun>>("analytics.runs.list", {
							...input,
							...(input.status === undefined ? {} : { status: Array.isArray(input.status) ? input.status : [input.status] }),
						})
						.then(page),
			},
			attributes: {
				list: (input = {}) => client.call<PaginatedResponse<AnalyticsAttributeKey>>("analytics.attributes.list", input).then(page),
			},
			steps: {
				get: (runId, stepId) => client.call<AnalyticsStep>("analytics.steps.get", { runId, stepId }),
				list: (input) => client.call<PaginatedResponse<AnalyticsStep>>("analytics.steps.list", input).then(page),
			},
			events: {
				get: (runId, eventId) => client.call<AnalyticsEvent>("analytics.events.get", { runId, eventId }),
				getMany: async (runId, eventIds) => (await client.call<AnalyticsEvent[] | null>("analytics.events.getMany", { runId, eventIds })) ?? [],
				list: (input) => client.call<PaginatedResponse<AnalyticsEvent>>("analytics.events.list", input).then(page),
				listByCorrelationId: (input) => client.call<PaginatedResponse<AnalyticsEvent>>("analytics.events.listByCorrelationId", input).then(page),
			},
			hooks: {
				get: (hookId, params) => client.call<AnalyticsHook>("analytics.hooks.get", { hookId, ...params }),
				list: (input) => client.call<PaginatedResponse<AnalyticsHook>>("analytics.hooks.list", input).then(page),
			},
			waits: {
				get: (runId, waitId) => client.call<AnalyticsWait>("analytics.waits.get", { runId, waitId }),
				list: (input) => client.call<PaginatedResponse<AnalyticsWait>>("analytics.waits.list", input).then(page),
			},
			...(usage ? { usage } : {}),
		};
	}
}

// normalizeSpec reads a handshake, with missing features off and unknown ones
// dropped.
function normalizeSpec(spec: Partial<RPC.Spec> | null): RPC.Spec {
	const features: Partial<Record<keyof RPC.Features, unknown>> = spec?.features ?? {};
	const flag = (key: keyof RPC.Features) => features[key] === true;
	return {
		rpcVersion: Number(spec?.rpcVersion ?? 0),
		specVersion: Number(spec?.specVersion ?? 0),
		deploymentId: typeof spec?.deploymentId === "string" ? spec.deploymentId : "",
		environment: typeof spec?.environment === "string" ? spec.environment : "",
		capabilities: spec?.capabilities ?? {},
		features: {
			analytics: flag("analytics"),
			usage: flag("usage"),
			setAttributes: flag("setAttributes"),
			deleteData: flag("deleteData"),
			regionalRunIds: flag("regionalRunIds"),
			manifest: flag("manifest"),
			streamRead: flag("streamRead"),
			streamWriteSession: flag("streamWriteSession"),
			getMany: flag("getMany"),
			cancelMany: flag("cancelMany"),
			eventsFeed: flag("eventsFeed"),
			maxQueueDelayMs: typeof features.maxQueueDelayMs === "number" ? features.maxQueueDelayMs : 0,
		},
	};
}

// usageError returns a usage read's failure with the code the SDK's readers
// check: USAGE_UNAVAILABLE for a World without usage for the run, and
// USAGE_READ_FAILED for one that could not read it. A missing run, and any
// other failure, is returned as it is.
function usageError(error: unknown): unknown {
	if (!(error instanceof RemoteWorldError) || error.sentinel === "run_not_found") {
		return error;
	}
	const code = error.is("usage_unavailable") ? USAGE_UNAVAILABLE : error.is("usage_read_failed") ? USAGE_READ_FAILED : undefined;
	if (!code) {
		return error;
	}
	return Object.assign(new Error(error.message), { name: "WorkflowWorldError", code, status: error.status, cause: error });
}
