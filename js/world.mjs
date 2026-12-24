// Answers the worker protocol's World calls with a Workflow SDK World
// (`@workflow/world`'s `World`), converting between the protocol's types
// and the World's: times as Unix milliseconds and `Date`s, where the SDK
// keeps a time as a `Date`, event data as `data` and `eventData`, and the
// World's errors as `WorldError`s.
import { shapes } from "./shapes.mjs";

/**
 * Makes a World call against a World and answers it as the protocol's
 * `{ok: WorldResult}` or `{err: WorldError}`. Calls the World has no method
 * for answer `unimplemented`, except `queue.queueBatch`, which queues one
 * message at a time without `queueBatch`, as the SDK does, and
 * `runs.getEncryptionKey`, which answers no key without
 * `getEncryptionKeyForRun`.
 *
 * @param {object} world The World: an object with the SDK's `runs`, `events` and `queue`.
 * @param {{method: string, input: any}} call The World call.
 */
export async function callWorld(world, call) {
  try {
    return { ok: await answer(world, call) };
  } catch (error) {
    return { err: worldError(error) };
  }
}

/**
 * Returns the protocol's `Capabilities` of a World, read from the SDK's
 * `world.capabilities`: `hookRetention` and `atomicStartHook` as `{active}`
 * when the World declares them, and every other capability as a boolean.
 *
 * @param {any} world
 */
export function capabilities(world) {
  const declared = world?.capabilities ?? {};
  const out = {};
  for (const key of ACTIVE_CAPABILITIES) {
    const value = declared[key];
    if (value !== null && typeof value === "object") out[key] = { active: value.active === true };
  }
  for (const key of FLAG_CAPABILITIES) out[key] = declared[key] === true;
  return out;
}

/**
 * Returns the protocol's `Features` of a World: the optional members it
 * has, and the queue's maximum delay, which is the SDK's 23 hours for
 * every World.
 *
 * @param {any} world
 */
export function features(world) {
  const runs = world?.runs ?? {};
  const events = world?.events ?? {};
  return {
    analytics: world?.analytics != null,
    setAttributes: typeof runs.experimentalSetAttributes === "function",
    deleteData: typeof runs.deleteDataMany === "function",
    regionalRunIds: typeof world?.regionForRunId === "function",
    createBatch: typeof events.createBatch === "function",
    maxQueueDelayMs: MAX_QUEUE_DELAY_MS,
    // `getManifest` is `@workflow/world-remote`'s; the SDK's Worlds have none.
    manifest: typeof world?.getManifest === "function",
    streamRead: typeof world?.streams?.get === "function",
    usage: world?.experimental_usage != null || world?.analytics?.usage != null,
    getMany: typeof runs.getMany === "function",
    cancelMany: typeof runs.cancelMany === "function",
    eventsFeed: typeof events.subscribe === "function",
  };
}

/**
 * Returns the environment a World writes in, for `DeliveryStart`'s
 * `environment`: `world.getEnvironment()`, as the SDK's runtime reads it, or
 * undefined when the World has none.
 *
 * @param {any} world
 */
export function environment(world) {
  const name = world?.getEnvironment?.();
  return typeof name === "string" && name !== "" ? name : undefined;
}

/**
 * Converts an error a World threw to the protocol's `WorldError`.
 *
 * @param {any} error
 */
export function worldError(error) {
  const status = typeof error?.status === "number" ? error.status : undefined;
  const sdkCode = typeof error?.code === "string" ? error.code : undefined;
  const known = KNOWN_ERRORS[error?.name];
  const out = {
    code: error?.worldCode ?? known?.code ?? codeOfStatus(status),
    message: String(error?.message ?? error),
  };
  const sentinel = error?.sentinel ?? known?.sentinel ?? sdkCode;
  if (sentinel) out.sentinel = sentinel;
  if (typeof error?.name === "string" && error.name !== "Error") out.name = error.name;
  if (typeof error?.retryAfter === "number") out.retryAfter = Math.ceil(error.retryAfter * 1000);
  if (error?.retryAfter instanceof Date) out.retryAt = error.retryAfter.getTime();
  if (error?.retryAt instanceof Date) out.retryAt = error.retryAt.getTime();
  if (error?.lockTick) out.lockTick = toProtocol(error.lockTick, "LockTickRef");
  if (Array.isArray(error?.lockHandoffs) && error.lockHandoffs.length > 0) {
    out.lockHandoffs = error.lockHandoffs.map((handoff) => toProtocol(handoff, "LockHandoff"));
  }
  if (typeof error?.conflictingRunId === "string") out.conflictingRunId = error.conflictingRunId;
  if (typeof error?.stepId === "string") out.stepId = error.stepId;
  return out;
}

/**
 * Converts a World's value to the protocol type `name`: it keeps the fields
 * the protocol defines, reads `data` from `eventData`, and turns `Date`s
 * into Unix milliseconds. A union takes the first of its variants whose
 * constant fields match and whose required fields are present. It throws
 * when a required field is missing.
 *
 * @param {any} value
 * @param {string} name A type of the protocol, such as `Run` or `Event`.
 */
export function toProtocol(value, name) {
  try {
    return protocolConverter(name)(value);
  } catch (error) {
    if (error instanceof ShapeError) throw new Error(`${name}${error.path}: ${error.reason}`);
    throw error;
  }
}

/**
 * Converts a value of the protocol type `name` to the World's form: Unix
 * milliseconds become `Date`s, except the times the SDK keeps as numbers
 * (a queue message's `stepCreatedAt`, `runContext.startedAt` and
 * `waitContinuation`'s times). A union takes its variant as `toProtocol`
 * does. A value with nothing to convert is returned as it is.
 *
 * @param {any} value
 * @param {string} name
 */
export function toWorld(value, name) {
  return worldConverter(name)(value);
}

// The capabilities the SDK declares as `{active}`.
const ACTIVE_CAPABILITIES = ["hookRetention", "atomicStartHook"];

// The capabilities the SDK declares as booleans, of those the protocol has.
const FLAG_CAPABILITIES = [
  "maxConcurrency",
  "inBandFence",
  "consumedThrough",
  "batchOutcomeBarrier",
  "rateLimits",
  "rateEventsInBatch",
  "locks",
  "lockTicks",
  "hookResumeDedup",
  "resolvedHookResume",
  "hookForceClaim",
  "deploymentAffinity",
];

// The furthest ahead the SDK queues a timer: its 23 hour hops
// (`WAIT_CONTINUATION_MAX_DELAY_SECONDS`), which it takes on every World.
const MAX_QUEUE_DELAY_MS = 82_800_000;

// The protocol times the SDK keeps as Unix milliseconds, by the type that
// holds them.
const SDK_MILLIS = {
  WorkflowInvokePayload: new Set(["stepCreatedAt"]),
  RunDispatchContext: new Set(["startedAt"]),
  WaitContinuation: new Set(["resumeAtMs", "hopAtMs"]),
};

// The errors the core branches on, by the SDK's class name.
const KNOWN_ERRORS = {
  EntityConflictError: { code: "conflict", sentinel: "entity_conflict" },
  RunExpiredError: { code: "conflict", sentinel: "run_expired" },
  InBandSupersededError: { code: "conflict", sentinel: "in_band_superseded" },
  HookConflictError: { code: "conflict", sentinel: "hook_conflict" },
  HookNotFoundError: { code: "not_found", sentinel: "hook_not_found" },
  WorkflowRunNotFoundError: { code: "not_found", sentinel: "run_not_found" },
  TooEarlyError: { code: "too_early", sentinel: "too_early" },
  ThrottleError: { code: "resource_exhausted", sentinel: "throttled" },
};

async function answer(world, { method, input }) {
  switch (method) {
    case "runs.get": {
      const run = await world.runs.get(input.runId, { resolveData: "all" });
      return { run: toProtocol(run, "Run") };
    }
    case "events.list": {
      const pagination = { sortOrder: "asc", ...input.pagination };
      const page = await world.events.list({ runId: input.runId, pagination, resolveData: input.resolveData ?? "all" });
      let data = page.data;
      if (input.resolveData === "none") {
        // A stripped event that had data reads as one with empty data, as
        // the SDK's own stripping leaves it.
        const full = await world.events.list({ runId: input.runId, pagination, resolveData: "all" });
        const hasData = new Set(full.data.filter((event) => "eventData" in event).map((event) => event.eventId));
        data = data.map((event) => ("eventData" in event || !hasData.has(event.eventId) ? event : { ...event, eventData: {} }));
      }
      const events = { data: data.map((event) => toProtocol(event, "Event")), hasMore: page.hasMore === true };
      if (page.cursor) events.cursor = page.cursor;
      if (page.snapshot) events.snapshot = { seq: page.snapshot.seq, seqInBand: page.snapshot.seqInBand };
      if (typeof page.maxEvents === "number") events.maxEvents = page.maxEvents;
      return { events };
    }
    case "events.get": {
      const event = await world.events.get(input.runId, input.eventId, { resolveData: "all" });
      return { event: { event: toProtocol(event, "Event") } };
    }
    case "events.create": {
      const { occurredAt, consumedThrough, ...fields } = worldEvent(input.event);
      const opts = input.options ?? {};
      const params = { skipPreload: true };
      if (opts.inBand) Object.assign(params, { inBand: true, expectedSeqInBand: opts.expectedSeqInBand });
      if (occurredAt) params.occurredAt = occurredAt;
      if (consumedThrough !== undefined && consumedThrough !== null) params.consumedThrough = consumedThrough;
      if (opts.eventCount !== undefined && opts.eventCount !== null) params.eventCount = opts.eventCount;
      if (opts.resumeId) params.resumeId = opts.resumeId;
      if (opts.resumePayloadDigest) params.resumePayloadDigest = opts.resumePayloadDigest;
      if (opts.afterStepBody) params.afterStepBody = true;
      if (opts.stepCreatedAt !== undefined && opts.stepCreatedAt !== null) params.stepCreatedAt = opts.stepCreatedAt;
      // An empty run ID asks the World to generate one for a run_created.
      return { event: await create(world, input.runId || null, fields, params) };
    }
    case "events.createBatch":
      return { eventBatch: await createBatch(world, input) };
    case "queue.queue": {
      const queued = await world.queue(input.queueName, queueMessage(input.message), queueOptions(input.opts));
      return { queued: queueResult(queued) };
    }
    case "queue.queueBatch": {
      const items = input.items.map((item) => ({ message: queueMessage(item.message), opts: queueOptions(item.opts) }));
      return { queuedBatch: await queueBatch(world, input.queueName, items) };
    }
    case "runs.getEncryptionKey": {
      // A World without keys stores its runs unencrypted.
      if (typeof world.getEncryptionKeyForRun !== "function") return { encryptionKey: null };
      const context = input.deploymentId ? { deploymentId: input.deploymentId } : undefined;
      const key = await world.getEncryptionKeyForRun(input.runId, context);
      return { encryptionKey: key ?? null };
    }
    case "locks.tick": {
      // Only a World that runs lock ticks has `locks`.
      if (typeof world.locks?.tick !== "function") throw unimplemented("locks.tick is not implemented");
      const result = await world.locks.tick({ id: input.id, deploymentId: input.deploymentId });
      const lockTick = { lockHandoffs: result.lockHandoffs ?? [] };
      if (result.next) lockTick.next = { id: input.id, at: result.next.at };
      return { lockTick: toProtocol(lockTick, "LockTickResult") };
    }
    default:
      throw unimplemented(`${method} is not implemented`);
  }
}

// Appends one event and answers its EventResult.
async function create(world, runId, event, params) {
  const result = await world.events.create(runId, event, params);
  if (!result.event) {
    // The SDK answers a run_started of a run already running with the run
    // alone.
    throw Object.assign(new Error(`Run ${runId} has already started`), {
      name: "EntityConflictError",
      sentinel: "run_already_started",
    });
  }
  const out = { event: result.event };
  for (const key of ["run", "step", "hook", "wait", "stepCreated", "maxEvents", "allocated", "events", "lockHandoffs", "lockTick"]) {
    if (result[key] !== undefined) out[key] = result[key];
  }
  if (result.events && result.hasMore) out.hasMore = true;
  return toProtocol(out, "EventResult");
}

// Appends a batch of events with the World's `events.createBatch` and
// answers its EventBatchResult. A World without it declares no
// `features.createBatch`, so the core writes one event at a time instead.
async function createBatch(world, input) {
  if (typeof world.events.createBatch !== "function") throw unimplemented("events.createBatch is not implemented");
  const requests = input.events.map((event) => {
    const { occurredAt, consumedThrough, ...fields } = worldEvent(event);
    const request = { event: fields };
    if (occurredAt) request.occurredAt = occurredAt;
    if (consumedThrough !== undefined && consumedThrough !== null) request.consumedThrough = consumedThrough;
    return request;
  });
  const params = {};
  if (input.inBand) Object.assign(params, { inBand: true, expectedSeqInBand: input.expectedSeqInBand });
  if (input.eventCount !== undefined && input.eventCount !== null) params.eventCount = input.eventCount;
  const batch = await world.events.createBatch(input.runId, requests, params);
  const out = {
    results: batch.results.map((item) => {
      if (!item.event) {
        const error = Object.assign(new Error(item.message ?? item.error), { status: item.status, code: item.error });
        return { err: worldError(error) };
      }
      const result = { event: item.event };
      for (const key of ["run", "step", "wait"]) {
        if (item[key] !== undefined) result[key] = item[key];
      }
      return { ok: toProtocol(result, "EventResult") };
    }),
  };
  if (batch.events) out.events = batch.events.map((event) => toProtocol(event, "Event"));
  if (batch.hasMore) out.hasMore = true;
  if (typeof batch.allocated === "number") out.allocated = batch.allocated;
  return out;
}

// A NewEvent in the World's form: its data as `eventData`.
function worldEvent(event) {
  const { data, ...rest } = toWorld(event, "NewEvent");
  return data === undefined || data === null ? rest : { ...rest, eventData: data };
}

// Queues messages with the World's `queueBatch`, or one at a time with
// `queue`, as the SDK does on a World without it, and answers each item's
// outcome.
async function queueBatch(world, queueName, items) {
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
  return results.map((result) => {
    if (result.error === undefined || result.error === null) return { ok: queueResult(result) };
    // A retryable failure may pass if the batch is queued again.
    return { err: { code: result.retryable ? "internal" : "invalid_argument", message: String(result.error) } };
  });
}

// A protocol queue message in the World's form, without the nulls the SDK's
// schemas refuse.
function queueMessage(message) {
  return toWorld(withoutNulls(message), "QueuePayload");
}

// Protocol queue options in the World's form, without their nulls.
function queueOptions(opts) {
  if (!opts) return undefined;
  const out = {};
  for (const [key, value] of Object.entries(opts)) {
    if (value !== null && value !== undefined) out[key] = value;
  }
  return out;
}

function queueResult(queued) {
  return queued?.messageId ? { messageId: String(queued.messageId) } : {};
}

function withoutNulls(value) {
  if (Array.isArray(value)) return value.map(withoutNulls);
  if (value === null || typeof value !== "object" || value instanceof Uint8Array) return value;
  const out = {};
  for (const [key, item] of Object.entries(value)) {
    if (item !== null && item !== undefined) out[key] = withoutNulls(item);
  }
  return out;
}

function unimplemented(message) {
  return Object.assign(new Error(message), { worldCode: "unimplemented" });
}

function codeOfStatus(status) {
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

// Shape walking. Each protocol type's converters are compiled from its shape
// on first use: a converter to the protocol, one to the World, and a
// matcher per union variant.

// A value that does not fit its shape: the reason, and the path to it.
class ShapeError extends Error {
  constructor(reason) {
    super(reason);
    this.reason = reason;
    this.path = "";
  }
}

// Prefixes a ShapeError's path with a step into its value.
function within(error, step) {
  if (error instanceof ShapeError) error.path = step + error.path;
  return error;
}

const protocolConverters = new Map();
const worldConverters = new Map();
const matchers = [new Map(), new Map()];

// The converter of a World value to the protocol type `name`.
function protocolConverter(name) {
  let convert = protocolConverters.get(name);
  if (!convert) {
    if (!shapes[name]) throw new Error(`${name} is not a protocol type`);
    let compiled;
    convert = (value) => (compiled ??= compileProtocol(shapes[name]))(value);
    protocolConverters.set(name, convert);
  }
  return convert;
}

// The converter of a value of the protocol type `name` to the World's form.
function worldConverter(name) {
  let convert = worldConverters.get(name);
  if (!convert) {
    if (!shapes[name]) throw new Error(`${name} is not a protocol type`);
    if (!worldTimes().has(name)) {
      convert = identity;
    } else {
      let compiled;
      convert = (value) => (compiled ??= compileWorld(shapes[name], name))(value);
    }
    worldConverters.set(name, convert);
  }
  return convert;
}

// Compiles the projection of a World value onto a protocol shape.
function compileProtocol(shape) {
  if (shape === true || Object.keys(shape).length === 0) return plain;
  if (shape.$ref) {
    const name = refName(shape);
    return name === "Timestamp" ? millis : protocolConverter(name);
  }
  const union = shape.oneOf ?? shape.anyOf;
  if (union) {
    const nullable = union.some((variant) => variant.type === "null");
    const variants = union
      .filter((variant) => variant.type !== "null")
      .map((variant) => [matcher(variant, false), compileProtocol(variant)]);
    const base = shape.properties ? compileProtocolObject({ properties: shape.properties, required: shape.required }) : undefined;
    return (value) => {
      if (value === null || value === undefined) {
        if (nullable) return null;
        throw new ShapeError("missing");
      }
      for (const [fits, convert] of variants) {
        if (!fits(value)) continue;
        const projected = convert(value);
        return base ? { ...base(value), ...projected } : projected;
      }
      throw new ShapeError(`no variant fits ${JSON.stringify(plain(value))}`);
    };
  }
  if (shape.contentEncoding === "base64") return bytes;
  if (shape.properties || shape.additionalProperties !== undefined) return compileProtocolObject(shape);
  const types = typesOf(shape);
  if (types.includes("array")) {
    const item = compileProtocol(shape.items ?? true);
    const required = shape.type === "array";
    return (value) => {
      if (!Array.isArray(value)) {
        if (required) throw new ShapeError("not an array");
        return value;
      }
      const out = new Array(value.length);
      for (let i = 0; i < value.length; i++) {
        try {
          out[i] = item(value[i]);
        } catch (error) {
          throw within(error, `[${i}]`);
        }
      }
      return out;
    };
  }
  return identity;
}

function compileProtocolObject(shape) {
  const fields = Object.entries(shape.properties ?? {}).map(([key, field]) => ({
    key,
    convert: compileProtocol(field),
    required: shape.required?.includes(key) ?? false,
    nullable: allowsNull(field),
  }));
  const extra =
    shape.additionalProperties && shape.additionalProperties !== false ? compileProtocol(shape.additionalProperties) : undefined;
  return (value) => {
    if (value === null || typeof value !== "object") throw new ShapeError("not an object");
    const out = {};
    for (const { key, convert, required, nullable } of fields) {
      let item = value[key];
      if (key === "data" && item === undefined) item = value.eventData;
      if (item === undefined || (item === null && !nullable)) {
        if (required) {
          if (!nullable) throw within(new ShapeError("missing"), `.${key}`);
          out[key] = null;
        }
        continue;
      }
      try {
        out[key] = convert(item);
      } catch (error) {
        throw within(error, `.${key}`);
      }
    }
    if (extra) {
      for (const key of Object.keys(value)) {
        try {
          out[key] = extra(value[key]);
        } catch (error) {
          throw within(error, `.${key}`);
        }
      }
    }
    return out;
  };
}

// Compiles the conversion of a protocol value to the World's form along a
// shape, whose fields are those of the type `owner`. A shape without times
// to convert compiles to `identity`.
function compileWorld(shape, owner) {
  if (!reachesTime(shape, owner, worldTimes())) return identity;
  if (shape.$ref) {
    const name = refName(shape);
    return name === "Timestamp" ? date : worldConverter(name);
  }
  const union = shape.oneOf ?? shape.anyOf;
  if (union) {
    const variants = union
      .filter((variant) => variant.type !== "null")
      .map((variant) => [matcher(variant, true), compileWorld(variant, owner)]);
    const base = shape.properties ? compileWorldObject({ properties: shape.properties }, owner) : identity;
    return (value) => {
      if (value === null || value === undefined) return value;
      const variant = variants.find(([fits]) => fits(value));
      if (!variant) return value;
      const injected = variant[1](value);
      if (base === identity) return injected;
      // The base's fields are converted from the value, over the variant's.
      return Object.assign(injected === value ? { ...value } : injected, base(value, true));
    };
  }
  if (shape.properties || shape.additionalProperties) return compileWorldObject(shape, owner);
  const item = compileWorld(shape.items ?? true, undefined);
  return (value) => (Array.isArray(value) ? value.map(item) : value);
}

// Compiles the conversion of an object's fields. With `only`, the converter
// returns only the converted fields.
function compileWorldObject(shape, owner) {
  const kept = SDK_MILLIS[owner];
  const times = worldTimes();
  const fields = Object.entries(shape.properties ?? {})
    .filter(([key, field]) => !kept?.has(key) && reachesTime(field, undefined, times))
    .map(([key, field]) => [key, compileWorld(field, undefined)]);
  const extra =
    shape.additionalProperties && shape.additionalProperties !== true
      ? compileWorld(shape.additionalProperties, undefined)
      : identity;
  const known = new Set(Object.keys(shape.properties ?? {}));
  return (value, only) => {
    if (value === null || typeof value !== "object" || Array.isArray(value) || value instanceof Uint8Array) return value;
    const out = only ? {} : { ...value };
    for (const [key, convert] of fields) {
      if (key in value) out[key] = convert(value[key]);
    }
    if (extra !== identity) {
      for (const key of Object.keys(value)) {
        if (!known.has(key)) out[key] = extra(value[key]);
      }
    }
    return out;
  };
}

// The protocol types that hold a time the World keeps as a `Date`, found
// once as a fixed point over the types that refer to each other.
let timeTypes;
function worldTimes() {
  if (timeTypes) return timeTypes;
  const found = new Set();
  for (let grew = true; grew; ) {
    grew = false;
    for (const [name, shape] of Object.entries(shapes)) {
      if (name === "Timestamp" || found.has(name) || !reachesTime(shape, name, found)) continue;
      found.add(name);
      grew = true;
    }
  }
  timeTypes = found;
  return found;
}

// Reports whether a shape, whose fields are those of the type `owner`, holds
// a time the World keeps as a `Date`, given the types known to.
function reachesTime(shape, owner, types) {
  if (shape === true || shape === false || shape === undefined) return false;
  if (shape.$ref) {
    const name = refName(shape);
    return name === "Timestamp" || types.has(name);
  }
  for (const variant of shape.oneOf ?? shape.anyOf ?? []) {
    if (reachesTime(variant, owner, types)) return true;
  }
  const kept = SDK_MILLIS[owner];
  for (const [key, field] of Object.entries(shape.properties ?? {})) {
    if (!kept?.has(key) && reachesTime(field, undefined, types)) return true;
  }
  return reachesTime(shape.items, undefined, types) || reachesTime(shape.additionalProperties, undefined, types);
}

// Compiles the check of whether a value has the form of a shape, at its top
// level: its type, its constant fields and its required fields. `protocol`
// tells a protocol value, whose times are numbers, from a World value.
function matcher(shape, protocol) {
  if (shape === true) return () => true;
  if (shape.$ref) {
    const name = refName(shape);
    if (name === "Timestamp") return protocol ? isNumber : isTime;
    const cache = matchers[protocol ? 1 : 0];
    let fits = cache.get(name);
    if (!fits) {
      let compiled;
      fits = (value) => (compiled ??= matcher(shapes[name], protocol))(value);
      cache.set(name, fits);
    }
    return fits;
  }
  const union = shape.oneOf ?? shape.anyOf;
  if (union) {
    const variants = union.map((variant) => matcher(variant, protocol));
    return (value) => variants.some((fits) => fits(value));
  }
  if (shape.contentEncoding === "base64") return isBytes;
  if (shape.const !== undefined) return (value) => value === shape.const;
  const types = typesOf(shape);
  const properties = shape.properties ?? {};
  const consts = Object.entries(properties)
    .map(([key, field]) => [key, constOf(field)])
    .filter(([, value]) => value !== undefined);
  const required = (shape.required ?? []).filter(
    (key) => properties[key] && constOf(properties[key]) === undefined && !allowsNull(properties[key]),
  );
  return (value) => {
    if (types.length > 0 && !types.some((type) => isType(value, type))) return false;
    for (const [key, constant] of consts) {
      if (value?.[key] !== constant) return false;
    }
    for (const key of required) {
      const item = key === "data" ? (value?.data ?? value?.eventData) : value?.[key];
      if (item === undefined || item === null) return false;
    }
    return true;
  };
}

// The constant a field holds, directly or through its type.
function constOf(field) {
  if (field.const !== undefined) return field.const;
  return field.$ref ? shapes[refName(field)]?.const : undefined;
}

function typesOf(shape) {
  return shape.type === undefined ? [] : Array.isArray(shape.type) ? shape.type : [shape.type];
}

function isType(value, type) {
  switch (type) {
    case "null":
      return value === null;
    case "object":
      return value !== null && typeof value === "object" && !Array.isArray(value) && !(value instanceof Uint8Array);
    case "array":
      return Array.isArray(value);
    case "integer":
      return Number.isInteger(value);
    case "number":
      return typeof value === "number";
    default:
      return typeof value === type;
  }
}

function isNumber(value) {
  return typeof value === "number";
}

function isTime(value) {
  return value instanceof Date || typeof value === "number";
}

function isBytes(value) {
  return value instanceof Uint8Array;
}

function allowsNull(shape) {
  if (shape === true) return true;
  if (shape.type === "null" || (Array.isArray(shape.type) && shape.type.includes("null"))) return true;
  return (shape.anyOf ?? shape.oneOf ?? []).some(allowsNull);
}

function refName(shape) {
  return shape.$ref.slice("#/$defs/".length);
}

function identity(value) {
  return value;
}

function bytes(value) {
  if (!(value instanceof Uint8Array)) throw new ShapeError("not bytes");
  return value;
}

function millis(value) {
  if (value instanceof Date) return value.getTime();
  if (typeof value === "number") return value;
  if (typeof value === "string") return Date.parse(value);
  throw new ShapeError("not a time");
}

function date(value) {
  return value === null || value === undefined ? value : new Date(value);
}

// A value the protocol takes as is (`Value`), without Dates.
function plain(value) {
  if (value instanceof Date) return value.getTime();
  if (Array.isArray(value)) return value.map(plain);
  if (value instanceof Uint8Array || value === null || typeof value !== "object") return value;
  const out = {};
  for (const key of Object.keys(value)) {
    const item = value[key];
    if (item !== undefined) out[key] = plain(item);
  }
  return out;
}
