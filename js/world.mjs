// Answers the worker protocol's World calls with a Workflow SDK World
// (`@workflow/world`'s `Storage`), converting between the protocol's types
// and the World's: times as Unix milliseconds and `Date`s, event data as
// `data` and `eventData`, the in-band fence as `inBandCount` and
// `inBand`/`expectedSeqInBand`, and the World's errors as `WorldError`s.
import { shapes } from "./shapes.mjs";

/**
 * Makes a World call against a World and answers it as the protocol's
 * `{ok: WorldResult}` or `{err: WorldError}`.
 *
 * @param {object} world The World: an object with the SDK's `runs` and `events`.
 * @param {{method: string, input: any}} call The World call.
 * @param {{specVersion?: number}} [options] `specVersion` is the spec version of the
 *   runs `events.createRun` creates.
 */
export async function callWorld(world, call, options = {}) {
  try {
    return { ok: await answer(world, call, options) };
  } catch (error) {
    return { err: worldError(error) };
  }
}

/**
 * Returns the protocol's `Capabilities` of a World: the SDK capabilities the
 * core reads, from `world.capabilities`, and `batch` when the World has
 * `events.createBatch`, as the SDK tells batch support.
 *
 * @param {any} world
 */
export function capabilitiesOf(world) {
  const declared = world?.capabilities ?? {};
  return {
    inBandFence: declared.inBandFence === true,
    batch: typeof world?.events?.createBatch === "function",
    deploymentAffinity: declared.deploymentAffinity === true,
    hookRetention: declared.hookRetention?.active === true,
    hookForceClaim: declared.hookForceClaim === true,
    lockTicks: declared.lockTicks === true,
  };
}

/**
 * Returns the environment a World writes in, for `DeliveryStart`'s
 * `environment`: `world.getEnvironment()`, as the SDK's runtime reads it, or
 * undefined when the World has none.
 *
 * @param {any} world
 */
export function environmentOf(world) {
  const environment = world?.getEnvironment?.();
  return typeof environment === "string" && environment !== "" ? environment : undefined;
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
 * into Unix milliseconds. It throws when a required field is missing.
 *
 * @param {any} value
 * @param {string} name A type of the protocol, such as `Run` or `Event`.
 */
export function toProtocol(value, name) {
  return project(value, { $ref: `#/$defs/${name}` }, name);
}

/**
 * Converts a value of the protocol type `name` to the World's form: Unix
 * milliseconds become `Date`s.
 *
 * @param {any} value
 * @param {string} name
 */
export function toWorld(value, name) {
  return inject(value, { $ref: `#/$defs/${name}` });
}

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

async function answer(world, { method, input }, options) {
  switch (method) {
    case "runs.get": {
      const run = await world.runs.get(input.runId, { resolveData: "all" });
      return { run: toProtocol({ ...run, inBandCount: await inBandCount(world, input.runId) }, "Run") };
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
      if (page.snapshot) events.snapshot = { eventCount: page.snapshot.seq, inBandCount: page.snapshot.seqInBand };
      if (typeof page.maxEvents === "number") events.maxEvents = page.maxEvents;
      return { events };
    }
    case "events.get": {
      const event = await world.events.get(input.runId, input.eventId, { resolveData: "all" });
      return { event: { event: toProtocol(event, "Event"), inBandCount: await inBandCount(world, input.runId) } };
    }
    case "events.createRun": {
      const { runId, fromRunStarted, ...data } = input;
      if (options.specVersion === undefined) throw unimplemented("events.createRun needs options.specVersion");
      const event = {
        eventType: fromRunStarted ? "run_started" : "run_created",
        specVersion: options.specVersion,
        eventData: toWorld(data, "RunCreatedData"),
      };
      return { event: await create(world, runId, event, {}, undefined) };
    }
    case "events.create": {
      const { data, ...rest } = toWorld(input.event, "NewEvent");
      const event = data === undefined || data === null ? rest : { ...rest, eventData: data };
      const { occurredAt, ...fields } = event;
      const opts = input.options ?? {};
      const params = { skipPreload: true };
      const fenced = opts.inBandCount !== undefined && opts.inBandCount !== null;
      if (fenced) Object.assign(params, { inBand: true, expectedSeqInBand: opts.inBandCount });
      if (occurredAt) params.occurredAt = occurredAt;
      if (opts.eventCount !== undefined && opts.eventCount !== null) params.eventCount = opts.eventCount;
      if (opts.resumeId) params.resumeId = opts.resumeId;
      if (opts.resumePayloadDigest) params.resumePayloadDigest = opts.resumePayloadDigest;
      if (opts.afterStepBody) params.afterStepBody = true;
      if (opts.stepCreatedAt !== undefined && opts.stepCreatedAt !== null) params.stepCreatedAt = opts.stepCreatedAt;
      return { event: await create(world, input.runId, fields, params, fenced ? opts.inBandCount : undefined) };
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
async function create(world, runId, event, params, expected) {
  const result = await world.events.create(runId, event, params);
  if (!result.event) {
    // The SDK answers a run_started of a run already running with the run
    // alone.
    throw Object.assign(new Error(`Run ${runId} has already started`), {
      name: "EntityConflictError",
      sentinel: "run_already_started",
    });
  }
  const out = {
    event: result.event,
    inBandCount: expected !== undefined ? expected + 1 : await inBandCount(world, runId),
  };
  for (const key of ["step", "hook", "wait", "stepCreated", "maxEvents", "events", "lockHandoffs", "lockTick"]) {
    if (result[key] !== undefined) out[key] = result[key];
  }
  if (result.run) out.run = { ...result.run, inBandCount: out.inBandCount };
  if (result.events && result.hasMore) out.moreEvents = true;
  return toProtocol(out, "EventResult");
}

// The run's in-band count, from the snapshot of a one-event read.
async function inBandCount(world, runId) {
  const page = await world.events.list({ runId, pagination: { sortOrder: "asc", limit: 1 }, resolveData: "none" });
  return page.snapshot?.seqInBand ?? 0;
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

// Projects a World value onto a protocol shape.
function project(value, shape, at) {
  if (shape === true || Object.keys(shape).length === 0) return plain(value);
  if (shape.$ref) {
    const name = shape.$ref.slice("#/$defs/".length);
    if (name === "Timestamp") return millis(value, at);
    return project(value, shapes[name], at);
  }
  const union = shape.oneOf ?? shape.anyOf;
  if (union) {
    if (value === null || value === undefined) {
      if (union.some((variant) => variant.type === "null")) return null;
      throw new Error(`${at}: missing`);
    }
    const variant = union.find((candidate) => fits(value, candidate));
    if (!variant) throw new Error(`${at}: no variant fits ${JSON.stringify(plain(value))}`);
    const projected = project(value, variant, at);
    if (!shape.properties) return projected;
    return { ...project(value, { properties: shape.properties, required: shape.required }, at), ...projected };
  }
  if (shape.contentEncoding === "base64") {
    if (!(value instanceof Uint8Array)) throw new Error(`${at}: not bytes`);
    return value;
  }
  if (shape.properties || shape.additionalProperties !== undefined) return object(value, shape, at);
  if (shape.type === "array" || (Array.isArray(shape.type) && Array.isArray(value))) {
    return value.map((item, i) => project(item, shape.items ?? true, `${at}[${i}]`));
  }
  return value;
}

function object(value, shape, at) {
  if (value === null || typeof value !== "object") throw new Error(`${at}: not an object`);
  const out = {};
  if (shape.properties) {
    for (const [key, field] of Object.entries(shape.properties)) {
      let item = value[key];
      if (key === "data" && item === undefined) item = value.eventData;
      if (item === undefined || (item === null && !allowsNull(field))) {
        if (shape.required?.includes(key)) {
          if (allowsNull(field)) out[key] = null;
          else throw new Error(`${at}.${key}: missing`);
        }
        continue;
      }
      out[key] = project(item, field, `${at}.${key}`);
    }
  }
  if (shape.additionalProperties && shape.additionalProperties !== false) {
    for (const [key, item] of Object.entries(value)) {
      out[key] = project(item, shape.additionalProperties, `${at}.${key}`);
    }
  }
  return out;
}

// Reports whether a value has the form of a shape, at its top level.
function fits(value, shape) {
  if (shape === true) return true;
  if (shape.$ref) {
    const name = shape.$ref.slice("#/$defs/".length);
    if (name === "Timestamp") return value instanceof Date || typeof value === "number";
    return fits(value, shapes[name]);
  }
  const union = shape.oneOf ?? shape.anyOf;
  if (union) return union.some((variant) => fits(value, variant));
  if (shape.contentEncoding === "base64") return value instanceof Uint8Array;
  if (shape.properties) {
    for (const [key, field] of Object.entries(shape.properties)) {
      if (field.const !== undefined && value?.[key] !== field.const) return false;
    }
  }
  if (shape.const !== undefined) return value === shape.const;
  const types = shape.type === undefined ? [] : Array.isArray(shape.type) ? shape.type : [shape.type];
  if (types.length === 0) return true;
  return types.some((type) => {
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
  });
}

function allowsNull(shape) {
  if (shape === true) return true;
  if (shape.type === "null" || (Array.isArray(shape.type) && shape.type.includes("null"))) return true;
  return (shape.anyOf ?? shape.oneOf ?? []).some(allowsNull);
}

function millis(value, at) {
  if (value instanceof Date) return value.getTime();
  if (typeof value === "number") return value;
  if (typeof value === "string") return Date.parse(value);
  throw new Error(`${at}: not a time`);
}

// A value the protocol takes as is (`Value`), without Dates.
function plain(value) {
  if (value instanceof Date) return value.getTime();
  if (Array.isArray(value)) return value.map(plain);
  if (value instanceof Uint8Array || value === null || typeof value !== "object") return value;
  return Object.fromEntries(Object.entries(value).filter(([, item]) => item !== undefined).map(([key, item]) => [key, plain(item)]));
}

// Converts a protocol value to the World's form along a shape.
function inject(value, shape) {
  if (value === null || value === undefined || shape === true) return value;
  if (shape.$ref) {
    const name = shape.$ref.slice("#/$defs/".length);
    if (name === "Timestamp") return new Date(value);
    return inject(value, shapes[name]);
  }
  const union = shape.oneOf ?? shape.anyOf;
  if (union) {
    const variant = union.find((candidate) => candidate.type !== "null" && fitsProtocol(value, candidate));
    if (!variant) return value;
    const injected = inject(value, variant);
    return shape.properties ? { ...inject(value, { properties: shape.properties }), ...injected } : injected;
  }
  if (Array.isArray(value)) return value.map((item) => inject(item, shape.items ?? true));
  if (typeof value !== "object" || value instanceof Uint8Array) return value;
  const out = { ...value };
  for (const [key, field] of Object.entries(shape.properties ?? {})) {
    if (key in out) out[key] = inject(out[key], field);
  }
  if (shape.additionalProperties && shape.additionalProperties !== false) {
    for (const key of Object.keys(out)) {
      if (!shape.properties?.[key]) out[key] = inject(out[key], shape.additionalProperties);
    }
  }
  return out;
}

// Reports whether a protocol value has the form of a shape.
function fitsProtocol(value, shape) {
  if (shape.$ref) {
    const name = shape.$ref.slice("#/$defs/".length);
    return name === "Timestamp" ? typeof value === "number" : fitsProtocol(value, shapes[name]);
  }
  return fits(value, shape);
}
