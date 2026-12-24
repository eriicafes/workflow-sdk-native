import type { Capabilities, WorldCall, WorldError, WorldResult } from "./protocol.js";

/**
 * Makes a World call against a Workflow SDK World (`@workflow/world`'s
 * `Storage`) and answers it in the protocol's form. Calls the World has no
 * method for answer `unimplemented`.
 */
export declare function callWorld(world: object, call: WorldCall): Promise<{ ok: WorldResult } | { err: WorldError }>;

/**
 * Returns the protocol's `Capabilities` of a Workflow SDK World: the SDK
 * capabilities the core reads, from `world.capabilities`, and `batch` when
 * the World has `events.createBatch`.
 */
export declare function capabilities(world: object): Capabilities;

/**
 * Returns the environment a Workflow SDK World writes in, for
 * `DeliveryStart`'s `environment`: `world.getEnvironment()`, or undefined
 * when the World has none.
 */
export declare function environment(world: object): string | undefined;

/** Converts an error a World threw to the protocol's `WorldError`. */
export declare function worldError(error: unknown): WorldError;

/**
 * Converts a World's value to the protocol type `name`: it keeps the fields
 * the protocol defines, reads `data` from `eventData`, and turns `Date`s into
 * Unix milliseconds. A union takes the first of its variants whose constant
 * fields match and whose required fields are present. It throws when a
 * required field is missing.
 */
export declare function toProtocol(value: unknown, name: string): unknown;

/**
 * Converts a value of the protocol type `name` to the World's form: Unix
 * milliseconds become `Date`s, except the times the SDK keeps as numbers.
 * A value with nothing to convert is returned as it is.
 */
export declare function toWorld(value: unknown, name: string): unknown;
