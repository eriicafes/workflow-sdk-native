// Answers the worker protocol's World calls with a Workflow SDK World
// (`@workflow/world`'s `World`). The core reads the World's own shapes, its
// `Date`s, `eventData` and declared capabilities, and writes times as `Date`s
// where the SDK keeps them as `Date`s, so values pass through as they are:
// this module only calls the World's methods and turns its errors into
// `WorldError`s.
import type { Capabilities, EventBatchResult, EventsCreateBatchInput, Limits, Optimizations, QueueBatchInput, QueueResult, WorldCall, WorldError, WorldErrorCode, WorldResult } from "./protocol.js";

type Env = Record<string, string | undefined>;

// What a World holds, answers and throws. The core reads its values as the
// protocol's, so they are passed on unchecked: a World may be of any version
// of the SDK.
type Untyped = any;

/** What `describeWorld` reads from a World: fields of a `Host`. */
export interface WorldDescription {
  capabilities?: Capabilities;
  specVersion?: number;
  methods: string[];
  environment?: string;
}

/**
 * Describes a World for a `Host`: its `capabilities` as it declares
 * them, the spec version it declares, its methods by their dotted names,
 * and the environment it writes in. It declares no queue limit, as the
 * Workflow SDK's Worlds declare none: a wait's timer hops at the SDK's 23
 * hours, or the host's `waitContinuationMaxDelay`.
 */
export function describeWorld(world: object): WorldDescription {
  const described: Untyped = world;
  const description: WorldDescription = { methods: methods(world) };
  if (described?.capabilities) description.capabilities = described.capabilities;
  if (typeof described?.specVersion === "number") description.specVersion = described.specVersion;
  const environment = described?.getEnvironment?.();
  if (typeof environment === "string" && environment !== "") description.environment = environment;
  return description;
}

/**
 * Reads the execution limits a host passes the core in `DeliveryStart.limits`
 * from the environment, as the Workflow SDK reads them in
 * `wait-continuation.ts` and its runtime:
 *
 * - `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS`: the longest hop of a
 *   wait's timer, an integer of at least 1 second, 23 hours unset.
 * - `WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS`: the near-elapsed
 *   threshold of waits, a nonnegative number of seconds.
 * - `WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS`: how often an orchestrator
 *   polls its run's log while it waits without the World's push, a
 *   nonnegative number of milliseconds; 0 turns the poll off.
 * - `WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS`: how often it polls
 *   while the push is up, a nonnegative number of milliseconds.
 * - `WORKFLOW_MAX_INLINE_STEPS`: the most steps an orchestrator runs
 *   inline, a nonnegative integer up to 16.
 * - `WORKFLOW_V2_TIMEOUT_MS`: how long an orchestrator keeps running steps
 *   inline, a positive number of milliseconds.
 * - `WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS`: how long before that window
 *   ends no inline step starts, a nonnegative number of milliseconds.
 * - `WORKFLOW_REPLAY_TIMEOUT_MS`: how long one replay may run, a positive
 *   number of milliseconds clamped to 30 seconds through 13 minutes.
 * - `WORKFLOW_MAX_EVENTS_OVERRIDE`: the most events a run may record, a
 *   positive integer.
 * - `WORKFLOW_MAX_QUEUE_DELIVERIES`: the most deliveries of a message, an
 *   integer from 1 to 48.
 * - `WORKFLOW_DEPLOYMENT_MISMATCH_MAX_RETRIES`: how often a delivery that
 *   reached another deployment queues its message again, a nonnegative
 *   integer.
 * - `WORKFLOW_ORCHESTRATOR_RATE_WAIT_MS`: how far ahead a rate limit slot
 *   may be for an orchestrator to wait for it, a nonnegative number of
 *   milliseconds; 0 turns the wait off.
 * - `WORKFLOW_REPLAY_DIVERGENCE_MAX_RETRIES`: how many replays a delivery makes after its replay
 *   diverged before the run fails, a nonnegative integer.
 * - `WORKFLOW_REPLAY_TIMEOUT_MAX_RETRIES`: how many deliveries may run out of replay budget
 *   before the run fails, a nonnegative integer.
 * - `WORKFLOW_ORCHESTRATOR_LINGER_MS`: how long an orchestrator with nothing left to run
 *   stays while its run waits on a background step, a nonnegative number of
 *   milliseconds; 0 turns every linger off.
 * - `WORKFLOW_ORCHESTRATOR_HOOK_LINGER_MS`: how long it stays while its run waits on
 *   open hooks alone, a nonnegative number of milliseconds.
 * - `WORKFLOW_ORCHESTRATOR_WAIT_LINGER_MS`: how far ahead its run's next wait may be
 *   due for it to stay until it is, a nonnegative number of milliseconds.
 * - `WORKFLOW_OPEN_WAIT_CLOCK_SKEW_MS`: how long before an open wait is due an orchestrator
 *   stops running ahead of its writes, a nonnegative integer of milliseconds.
 * - `WORKFLOW_ORCHESTRATOR_READ_TIMEOUT_MS`: how long an orchestrator's poll of its run's log
 *   may take before it is abandoned, a nonnegative number of milliseconds; 0 reads
 *   without a deadline.
 * - `WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD`: when an orchestrator warns of a step the run
 *   keeps repeating, a nonnegative integer; 0 turns the warning off.
 * - `WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD`: when it warns of a step that keeps running
 *   out of retries, a nonnegative integer; 0 turns the warning off.
 * - `WORKFLOW_RUN_AHEAD_DEPTH`: how many inline step outcomes an orchestrator
 *   hands its workflow before they are written, an integer the core caps at 16; 0
 *   turns running ahead off.
 * - `WORKFLOW_ALLOW_SPECULATIVE_DECISIONS`: `1` or `true` allows speculative decisions
 *   for runs whose start stamped no setting, `0` or `false` forbids them for every
 *   run.
 *
 * As the SDK's `envNumber`, a value that isn't a finite number, or an integer
 * where one is wanted, is ignored, and one below the minimum or above the
 * maximum is clamped to it, each with the SDK's warning, once per process
 * and value. A warning threshold that isn't a nonnegative integer is ignored
 * with the SDK's warning too. Unset limits are left out, for the core's
 * defaults.
 */
export function limits(env: Env = process.env): Partial<Limits> {
  const out: Partial<Limits> = {};
  const maxDelay = envSeconds(env, "WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS", 82_800, { integer: true, min: 1 });
  if (maxDelay !== undefined) out.waitContinuationMaxDelay = maxDelay;
  const threshold = envSeconds(env, "WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS", 2, { min: 0 });
  if (threshold !== undefined) out.nearElapsedWaitThreshold = threshold;
  const poll = envMillis(env, "WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS");
  if (poll !== undefined) out.orchestratorPollInterval = poll;
  const feedPoll = envMillis(env, "WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS");
  if (feedPoll !== undefined) out.orchestratorFeedPollInterval = feedPoll;
  const inlineSteps = envInteger(env, "WORKFLOW_MAX_INLINE_STEPS", { min: 0, max: 16 });
  if (inlineSteps !== undefined) out.maxInlineSteps = inlineSteps;
  const window = envMillis(env, "WORKFLOW_V2_TIMEOUT_MS");
  if (window !== undefined && window > 0) out.maxInlineStepsDuration = window;
  const margin = envMillis(env, "WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS");
  if (margin !== undefined) out.inlineStepDeadlineMargin = margin;
  const replay = envMillis(env, "WORKFLOW_REPLAY_TIMEOUT_MS");
  if (replay !== undefined && replay > 0) out.replayTimeout = Math.min(Math.max(replay, 30_000), 780_000);
  const maxEvents = envInteger(env, "WORKFLOW_MAX_EVENTS_OVERRIDE", { min: 1 });
  if (maxEvents !== undefined) out.maxEvents = maxEvents;
  const deliveries = envNumber(env, "WORKFLOW_MAX_QUEUE_DELIVERIES", 48, { integer: true, min: 1, max: 48 });
  if (deliveries !== undefined) out.maxDeliveries = deliveries;
  const mismatch = envNumber(env, "WORKFLOW_DEPLOYMENT_MISMATCH_MAX_RETRIES", 3, { integer: true, min: 0 });
  if (mismatch !== undefined) out.deploymentMismatchMaxRetries = mismatch;
  const rateWait = envMillis(env, "WORKFLOW_ORCHESTRATOR_RATE_WAIT_MS");
  if (rateWait !== undefined) out.rateWait = rateWait;
  const divergence = envNumber(env, "WORKFLOW_REPLAY_DIVERGENCE_MAX_RETRIES", 3, { integer: true });
  if (divergence !== undefined) out.replayDivergenceMaxRetries = divergence;
  const timeoutRetries = envNumber(env, "WORKFLOW_REPLAY_TIMEOUT_MAX_RETRIES", 3, { integer: true });
  if (timeoutRetries !== undefined) out.replayTimeoutMaxRetries = timeoutRetries;
  const linger = envMillis(env, "WORKFLOW_ORCHESTRATOR_LINGER_MS");
  if (linger !== undefined) out.orchestratorLinger = linger;
  const hookLinger = envMillis(env, "WORKFLOW_ORCHESTRATOR_HOOK_LINGER_MS");
  if (hookLinger !== undefined) out.orchestratorHookLinger = hookLinger;
  const waitLinger = envMillis(env, "WORKFLOW_ORCHESTRATOR_WAIT_LINGER_MS");
  if (waitLinger !== undefined) out.orchestratorWaitLinger = waitLinger;
  const waitSkew = envNumber(env, "WORKFLOW_OPEN_WAIT_CLOCK_SKEW_MS", 30_000, { integer: true, min: 0 });
  if (waitSkew !== undefined) out.openWaitClockSkew = waitSkew;
  const readTimeout = envMillis(env, "WORKFLOW_ORCHESTRATOR_READ_TIMEOUT_MS");
  if (readTimeout !== undefined) out.orchestratorReadTimeout = readTimeout;
  const repeated = envThreshold(env, "WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD", 100);
  if (repeated !== undefined) out.repeatedStepWarningThreshold = repeated;
  const exhausted = envThreshold(env, "WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD", 10);
  if (exhausted !== undefined) out.retryExhaustionWarningThreshold = exhausted;
  const runAhead = envNumber(env, "WORKFLOW_RUN_AHEAD_DEPTH", 10, { integer: true, min: 0 });
  if (runAhead !== undefined) out.runAheadDepth = runAhead;
  const speculative = env.WORKFLOW_ALLOW_SPECULATIVE_DECISIONS;
  if (speculative === "1" || speculative === "true") out.allowSpeculativeDecisions = true;
  else if (speculative === "0" || speculative === "false") out.allowSpeculativeDecisions = false;
  return out;
}

/**
 * Reads the runtime optimizations a host passes the core in
 * `DeliveryStart.optimizations` from the environment, as the Workflow SDK
 * reads them in `runtime/constants.ts`:
 *
 * - `WORKFLOW_TURBO`: turbo mode, on unless `0` or `false`.
 * - `WORKFLOW_OPTIMISTIC_INLINE_START`: `0` or `false` turns off the
 *   optimistic start of inline steps, and of a background step's first
 *   delivery.
 * - `WORKFLOW_OPTIMISTIC_BACKGROUND_START`: `1` or `true` turns on the
 *   optimistic start of a background step's first delivery.
 * - `WORKFLOW_RETAINED_VM`: `0` or `false` starts the workflow over on
 *   every replay of an orchestrator delivery.
 *
 * Letter case is ignored. A setting that leaves the SDK's default is left out.
 */
export function optimizations(env: Env = process.env): Partial<Optimizations> {
  const out: Partial<Optimizations> = {};
  if (flag(env.WORKFLOW_TURBO) === false) out.turbo = false;
  if (flag(env.WORKFLOW_OPTIMISTIC_INLINE_START) === false) out.optimisticInlineStart = false;
  if (flag(env.WORKFLOW_OPTIMISTIC_BACKGROUND_START) === true) out.optimisticBackgroundStart = true;
  if (flag(env.WORKFLOW_RETAINED_VM) === false) out.retainedWorkflow = false;
  return out;
}

// Reads `0` or `false` as false and `1` or `true` as true, in any case.
function flag(raw: string | undefined): boolean | undefined {
  const value = raw?.toLowerCase();
  if (value === "0" || value === "false") return false;
  if (value === "1" || value === "true") return true;
  return undefined;
}

// Reads a nonnegative number of milliseconds; anything else is ignored.
function envMillis(env: Env, name: string): number | undefined {
  const raw = env[name];
  if (raw === undefined || raw === "") return undefined;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed < 0) return undefined;
  return Math.floor(parsed);
}

type Bounds = { min?: number; max?: number; integer?: boolean };

// Reads an integer: one above the maximum is clamped to it, and one below
// the minimum is ignored.
function envInteger(env: Env, name: string, { min = 0, max = Infinity }: Bounds): number | undefined {
  const raw = env[name];
  if (raw === undefined || raw === "") return undefined;
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < min) return undefined;
  return Math.min(parsed, max);
}

// Reads a number as the SDK's `envNumber` does, with its warnings: a value
// that isn't a finite number (or integer) is ignored, for the default
// `fallback`, and one out of `[min, max]` is clamped.
function envNumber(env: Env, name: string, fallback: number, { min = 0, max, integer = false }: Bounds): number | undefined {
  const raw = env[name];
  if (raw === undefined || raw === "") return undefined;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || (integer && !Number.isInteger(parsed))) {
    warnOnce(`${name}=${raw}`, `Ignoring ${name}: not a ${integer ? "finite integer" : "finite number"}; using default ${fallback}`);
    return undefined;
  }
  if (parsed < min) {
    warnOnce(`${name}=${raw}`, `${name} below minimum ${min}; clamped`);
    return min;
  }
  if (max !== undefined && parsed > max) {
    warnOnce(`${name}=${raw}`, `${name} above maximum ${max}; clamped`);
    return max;
  }
  return parsed;
}

// Reads seconds as the SDK's `envNumber` does, in milliseconds.
function envSeconds(env: Env, name: string, fallback: number, options: Bounds): number | undefined {
  const seconds = envNumber(env, name, fallback, options);
  return seconds === undefined ? undefined : Math.floor(seconds * 1000);
}

// Reads a warning threshold as the SDK's repeated-step and retry-exhaustion
// warnings read theirs: a value that isn't a nonnegative integer is ignored,
// for the default `fallback`, with the SDK's warning once per value.
function envThreshold(env: Env, name: string, fallback: number): number | undefined {
  const raw = env[name];
  if (!raw) return undefined;
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < 0) {
    warnOnce(`${name}=${raw}`, `Ignoring ${name}: not a nonnegative integer; using default`, "[workflow-sdk]", { raw, defaultValue: fallback });
    return undefined;
  }
  return parsed;
}

// The `name=value` pairs this process warned about, shared with the SDK's
// `@workflow/world` `warnOnce`, so a value warns once per process.
const warnedEnvValues: Set<string> = ((globalThis as Untyped)[Symbol.for("@workflow/world//warnedEnvValues/v1")] ??= new Set());

// Warns `[workflow] <message>` once per process for `key`, as the SDK's
// `warnOnce`; `attributes` are logged with it.
function warnOnce(key: string, message: string, prefix = "[workflow]", attributes?: object): void {
  if (warnedEnvValues.has(key)) return;
  warnedEnvValues.add(key);
  if (attributes === undefined) console.warn(`${prefix} ${message}`);
  else console.warn(`${prefix} ${message}`, attributes);
}

/**
 * Lists a World's methods by their dotted names, as `events.createBatch`:
 * its own and those of the objects it holds, such as `runs` and `events`,
 * and of theirs, such as `analytics.runs.list`.
 */
export function methods(world: object): string[] {
  const names: string[] = [];
  const walk = (object: Untyped, prefix: string, depth: number) => {
    for (const key of keys(object)) {
      const value = object[key];
      if (typeof value === "function") {
        names.push(`${prefix}${key}`);
      } else if (depth < 3 && value !== null && typeof value === "object" && !Array.isArray(value) && !ArrayBuffer.isView(value)) {
        walk(value, `${prefix}${key}.`, depth + 1);
      }
    }
  };
  walk(world, "", 1);
  return names;
}

/**
 * Makes a World call against a World and answers it as the protocol's
 * `{ok: WorldResult}` or `{err: WorldError}`. Calls the World has no method
 * for answer `unimplemented`, except `queue.queueBatch`, which queues one
 * message at a time without `queueBatch`, as the SDK does,
 * `streams.writeMulti`, which writes one chunk at a time without
 * `writeMulti`, and `runs.getEncryptionKey`, which answers no key without
 * `getEncryptionKeyForRun`. `onError` gets the error the World threw and
 * the `WorldError` the core gets, so a host can rethrow the World's own
 * error when the delivery fails on it. `signal` aborts a read of a run's log.
 */
export async function callWorld(
  world: object,
  call: WorldCall,
  onError?: (thrown: unknown, err: WorldError) => void,
  signal?: AbortSignal,
): Promise<{ ok: WorldResult } | { err: WorldError }> {
  try {
    return { ok: await answer(world, call, signal) };
  } catch (error) {
    const err = worldError(error);
    onError?.(error, err);
    return { err };
  }
}

/**
 * Converts an error a World threw to the protocol's `WorldError`.
 */
export function worldError(thrown: unknown): WorldError {
  const error: Untyped = thrown;
  const status = typeof error?.status === "number" ? error.status : undefined;
  const sdkCode = typeof error?.code === "string" ? error.code : undefined;
  const known = KNOWN_ERRORS[error?.name];
  const out: WorldError = {
    code: error?.worldCode ?? known?.code ?? codeOfStatus(status),
    message: String(error?.message ?? error),
  };
  // The SDK's code names a conflict more precisely than its class.
  const sentinel = error?.sentinel ?? (sdkCode && SDK_CODES[sdkCode]) ?? known?.sentinel ?? sdkCode;
  if (sentinel) out.sentinel = sentinel;
  if (status !== undefined) out.status = status;
  if (isContractError(error, status)) Object.assign(out, { code: "invalid_argument", sentinel: "world_contract" });
  if (typeof error?.name === "string" && error.name !== "Error") out.name = error.name;
  if (typeof error?.retryAfter === "number") out.retryAfter = Math.ceil(error.retryAfter * 1000);
  if (error?.retryAfter instanceof Date) out.retryAt = error.retryAfter;
  if (typeof error?.seq === "number") out.seq = error.seq;
  if (typeof error?.seqInBand === "number") out.seqInBand = error.seqInBand;
  if (error?.retryAt instanceof Date) out.retryAt = error.retryAt;
  if (error?.lockTick) out.lockTick = error.lockTick;
  if (Array.isArray(error?.lockHandoffs) && error.lockHandoffs.length > 0) out.lockHandoffs = error.lockHandoffs;
  if (typeof error?.conflictingRunId === "string") out.conflictingRunId = error.conflictingRunId;
  if (typeof error?.claimedByRunId === "string") out.conflictingRunId = error.claimedByRunId;
  if (typeof error?.claimedByHookId === "string") out.claimedByHookId = error.claimedByHookId;
  if (typeof error?.token === "string" && HOOK_REFUSALS.has(error.name)) out.token = error.token;
  if (typeof error?.stepId === "string") out.stepId = error.stepId;
  return out;
}

/**
 * Whether a World's answer broke its contract, as the SDK's
 * `isWorldContractError`: a body it could not parse or that does not match
 * its schema, which no other delivery reads better.
 */
function isContractError(error: Untyped, status: number | undefined): boolean {
  if (error?.name !== "WorkflowWorldError" || status !== undefined) return false;
  const message = String(error.message);
  return (
    CONTRACT_CODES.has(error.code) ||
    message.startsWith("Failed to parse response body for ") ||
    message.startsWith("Schema validation failed for ") ||
    error.cause?.name === "ZodError"
  );
}

const CONTRACT_CODES = new Set(["PARSE_ERROR", "SCHEMA_VALIDATION", "WORLD_CONTRACT_ERROR"]);

// The errors that refuse a hook for a token another run holds.
const HOOK_REFUSALS = new Set(["HookConflictError", "HookForceClaimedError"]);

const KNOWN_ERRORS: Record<string, { code: WorldErrorCode; sentinel: string } | undefined> = {
  EntityConflictError: { code: "conflict", sentinel: "entity_conflict" },
  RunExpiredError: { code: "conflict", sentinel: "run_expired" },
  InBandSupersededError: { code: "conflict", sentinel: "in_band_superseded" },
  HookConflictError: { code: "conflict", sentinel: "hook_conflict" },
  HookForceClaimedError: { code: "conflict", sentinel: "hook_force_claimed" },
  HookNotFoundError: { code: "not_found", sentinel: "hook_not_found" },
  WorkflowRunNotFoundError: { code: "not_found", sentinel: "run_not_found" },
  TooEarlyError: { code: "too_early", sentinel: "too_early" },
  ThrottleError: { code: "resource_exhausted", sentinel: "throttled" },
};

// The spec version of a run stored without one, the SDK's
// `SPEC_VERSION_LEGACY`.
const SPEC_VERSION_LEGACY = 1;
// The first spec version whose runs the core orchestrates, the SDK's
// `SPEC_VERSION_SINGLE_ORCHESTRATOR`.
const SINGLE_ORCHESTRATOR_SPEC = 9;

// The SDK's error codes the core branches on, by their sentinels.
const SDK_CODES: Record<string, string | undefined> = { "run-already-started": "run_already_started" };

async function answer(world: Untyped, call: WorldCall, signal?: AbortSignal): Promise<WorldResult> {
  const { method, input }: { method: string; input: Untyped } = call;
  switch (method) {
    case "runs.get": {
      const run = await world.runs.get(input.runId, { resolveData: input.resolveData ?? "all" });
      // A World that answers no run has none, as the SDK reads it.
      if (!run) throw Object.assign(new Error(`Workflow run "${input.runId}" not found`), { name: "WorkflowRunNotFoundError" });
      return { run: storedRun(run) };
    }
    case "events.list": {
      const pagination = { sortOrder: "asc", ...input.pagination };
      const page = await world.events.list({
        runId: input.runId,
        pagination,
        resolveData: input.resolveData ?? "all",
        // The core reads only the logs of runs of its own orchestrator, whose
        // `snapshot` a World may report for their spec version alone.
        specVersion: SINGLE_ORCHESTRATOR_SPEC,
        ...(signal ? { signal } : {}),
      });
      return { events: withoutNoopData(withMaxEvents(page)) };
    }
    case "events.listByCorrelationId": {
      const pagination = { sortOrder: "asc", ...input.pagination };
      const page = await world.events.listByCorrelationId({
        correlationId: input.correlationId,
        pagination,
        resolveData: input.resolveData ?? "all",
        ...(input.runId ? { runId: input.runId } : {}),
      });
      return { events: withoutNoopData(page) };
    }
    case "events.get":
      return { event: { event: await world.events.get(input.runId, input.eventId, { resolveData: "all" }) } };
    case "events.create": {
      const { occurredAt, consumedThrough, ...event } = worldEvent(input.event);
      const params = { ...input.options };
      // The SDK marks the writes it makes outside the run's orchestrator,
      // such as a step's start and outcome, out-of-band (`inBand: false`);
      // a run's creation carries no mark.
      if (!params.inBand && event.eventType !== "run_created") params.inBand = false;
      if (occurredAt) params.occurredAt = occurredAt;
      if (consumedThrough !== undefined) params.consumedThrough = consumedThrough;
      // An empty run ID asks the World to generate one for a run_created.
      return { event: withWrittenEvent(withMaxEvents(await world.events.create(input.runId || null, event, params)), input.runId, event) };
    }
    case "events.createBatch":
      return { eventBatch: await createBatch(world, input) };
    case "queue.queue":
      return { queued: queueResult(await world.queue(input.queueName, input.message, input.opts)) };
    case "queue.queueBatch":
      return { queuedBatch: await queueBatch(world, input.queueName, input.items) };
    case "runs.getEncryptionKey": {
      // A World without keys stores its runs unencrypted.
      if (typeof world.getEncryptionKeyForRun !== "function") return { encryptionKey: null };
      const context = input.deploymentId ? { deploymentId: input.deploymentId } : undefined;
      const key = await world.getEncryptionKeyForRun(input.runId, context);
      return { encryptionKey: key ?? null };
    }
    case "streams.writeMulti": {
      const { runId, name, chunks } = input;
      if (typeof world.streams.writeMulti === "function") await world.streams.writeMulti(runId, name, chunks);
      else for (const chunk of chunks) await world.streams.write(runId, name, chunk);
      return "done";
    }
    case "streams.close":
      await world.streams.close(input.runId, input.name);
      return "done";
    case "hooks.getByToken":
      return { hook: withSpecVersion(await world.hooks.getByToken(input.token, { resolveData: input.resolveData ?? "all" })) };
    case "locks.tick": {
      // Only a World that runs lock ticks has `locks`.
      if (typeof world.locks?.tick !== "function") throw unimplemented("locks.tick is not implemented");
      const result = await world.locks.tick({ id: input.id, deploymentId: input.deploymentId });
      const lockTick: Untyped = { lockHandoffs: result.lockHandoffs ?? [] };
      if (result.next) lockTick.next = { id: input.id, at: result.next.at };
      return { lockTick };
    }
    default:
      throw unimplemented(`${method} is not implemented`);
  }
}

// Appends a batch of events with the World's `events.createBatch` and
// answers its EventBatchResult. A World without it has no
// `events.createBatch` method, so the core writes one event at a time.
async function createBatch(world: Untyped, input: EventsCreateBatchInput): Promise<EventBatchResult> {
  if (typeof world.events.createBatch !== "function") throw unimplemented("events.createBatch is not implemented");
  const requests = input.events.map((newEvent) => {
    const { occurredAt, consumedThrough, ...event } = worldEvent(newEvent);
    const request: Untyped = { event };
    if (occurredAt) request.occurredAt = occurredAt;
    if (consumedThrough !== undefined) request.consumedThrough = consumedThrough;
    return request;
  });
  const params: Untyped = {};
  if (input.inBand) Object.assign(params, { inBand: true, expectedSeqInBand: input.expectedSeqInBand });
  if (input.eventCount !== undefined) params.eventCount = input.eventCount;
  const batch = await world.events.createBatch(input.runId, requests, params);
  return {
    ...batch,
    events: withoutSealedData(batch.events),
    results: batch.results.map((item: Untyped, i: number) => {
      if (item.event || (item.error === undefined && (item.status ?? 200) === 200)) return { ok: withWrittenEvent(withMaxEvents(item), input.runId, requests[i].event) };
      return { err: worldError(Object.assign(new Error(item.message ?? item.error), { status: item.status, code: item.error })) };
    }),
  };
}

// The largest event ceiling the protocol carries: a run without one.
const UNBOUNDED_EVENTS = 0xffffffff;

// A World's answer with its event ceiling as the protocol carries it. A
// World marks a run without a ceiling with a larger number
// (`Number.MAX_SAFE_INTEGER`), which reads as the protocol's own unbounded
// ceiling.
function withMaxEvents(result: Untyped): Untyped {
  if (result?.run) result = { ...result, run: storedRun(result.run) };
  for (const entity of ["step", "hook"]) {
    if (result?.[entity]) result = { ...result, [entity]: withSpecVersion(result[entity]) };
  }
  // A step's record without its name, as a World answers a start that found no
  // step_created: the core reads none.
  if (result?.step && typeof result.step.stepName !== "string") {
    const { step: _, ...rest } = result;
    result = rest;
  }
  if (typeof result?.maxEvents !== "number" || result.maxEvents <= UNBOUNDED_EVENTS) return result;
  return { ...result, maxEvents: UNBOUNDED_EVENTS };
}

// The payload fields of an event's data.
const PAYLOAD_FIELDS = ["input", "output", "result", "error", "metadata", "payload"];

// A write's result without the payloads its event's data holds as anything
// but bytes, such as the references a World answers a create with in place
// of the bytes: the core takes the payloads the write sent instead. An event
// the World answers without its ID, its run or its type is the one sent, and
// joins no log.
function withWrittenEvent(result: Untyped, runId: string, sent: object): Untyped {
  if (result?.event && !(result.event.eventId && result.event.runId && result.event.eventType)) {
    result = { ...result, event: { ...sent, createdAt: new Date(), ...result.event, runId: result.event.runId ?? runId, eventId: result.event.eventId ?? "" } };
  }
  const events = withoutSealedData(result?.events);
  if (events !== result?.events) result = { ...result, events };
  const data = result?.event?.eventData;
  if (!data || !PAYLOAD_FIELDS.some((field) => field in data && !(data[field] instanceof Uint8Array))) return result;
  const eventData = { ...data };
  for (const field of PAYLOAD_FIELDS) {
    if (field in eventData && !(eventData[field] instanceof Uint8Array)) delete eventData[field];
  }
  return { ...result, event: { ...result.event, eventData } };
}

// A page of a log whose sealed slots, `noop` events, hold no data, also when
// the World kept the refused event's.
function withoutNoopData(page: Untyped): Untyped {
  const data = withoutSealedData(page?.data);
  return data === page?.data ? page : { ...page, data };
}

// The events a write reports, as `withoutNoopData` has them.
function withoutSealedData(events: Untyped[] | undefined): Untyped {
  if (!events?.some((event) => event.eventType === "noop" && event.eventData !== undefined)) return events;
  return events.map((event) => {
    if (event.eventType !== "noop") return event;
    const { eventData: _, ...noop } = event;
    return noop;
  });
}

// A run with the fields the protocol requires. One a World reads without a
// spec version is on record with none (`0`), which tells nothing of the
// orchestrator that runs it, as the SDK's `handOffToRunOrchestrator` has it.
function storedRun(run: Untyped): Untyped {
  if (!run || (run.specVersion !== undefined && run.workflowName !== undefined && run.status !== undefined && run.createdAt && run.updatedAt)) return run;
  const createdAt = run.createdAt ?? new Date();
  return { specVersion: 0, workflowName: "", status: "running", ...run, createdAt, updatedAt: run.updatedAt ?? createdAt };
}

// A step or hook a World stores without a spec version is a legacy one,
// as the SDK reads it (`run.specVersion ?? SPEC_VERSION_LEGACY`).
function withSpecVersion(entity: Untyped): Untyped {
  if (!entity || entity.specVersion !== undefined) return entity;
  return { ...entity, specVersion: SPEC_VERSION_LEGACY };
}

// A new event in the World's form: its data as `eventData`.
function worldEvent({ data, ...event }: Untyped): Untyped {
  return data === undefined ? event : { ...event, eventData: data };
}

// Queues messages with the World's `queueBatch`, or one at a time with
// `queue`, as the SDK does on a World without it, and answers each item's
// outcome.
async function queueBatch(world: Untyped, queueName: string, items: QueueBatchInput["items"]): Promise<Untyped> {
  if (typeof world.queueBatch !== "function") {
    return Promise.all(
      items.map(async ({ message, opts }) => {
        try {
          return { ok: queueResult(await world.queue(queueName, message, opts)) };
        } catch (error) {
          return { err: worldError(error) };
        }
      }),
    );
  }
  const results = await world.queueBatch(queueName, items);
  if (!Array.isArray(results) || results.length !== items.length) {
    // An omitted result can't be told from a message never queued.
    throw new Error(`queueBatch answered ${results?.length} results for ${items.length} messages`);
  }
  return results.map((result: Untyped) => {
    if (result.error === undefined || result.error === null) return { ok: queueResult(result) };
    // A retryable failure may pass if the batch is queued again.
    return { err: { code: result.retryable ? "internal" : "invalid_argument", message: String(result.error) } };
  });
}

function queueResult(queued: Untyped): QueueResult {
  return queued?.messageId ? { messageId: String(queued.messageId) } : {};
}

// The names of an object's properties, its prototypes' included.
function keys(value: object): Set<string> {
  const names = new Set<string>();
  for (let object = value; object && object !== Object.prototype && object !== Function.prototype; ) {
    for (const name of Object.getOwnPropertyNames(object)) {
      if (name !== "constructor") names.add(name);
    }
    object = Object.getPrototypeOf(object);
  }
  return names;
}

function unimplemented(message: string): Error {
  return Object.assign(new Error(message), { worldCode: "unimplemented" });
}

function codeOfStatus(status: number | undefined): WorldErrorCode {
  switch (status) {
    case 400:
    case 422:
      return "invalid_argument";
    case 404:
      return "not_found";
    case 409:
    case 410:
    case 412:
      return "conflict";
    case 425:
      return "too_early";
    case 429:
      return "resource_exhausted";
    default:
      return "internal";
  }
}
