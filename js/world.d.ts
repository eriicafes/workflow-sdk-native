import type { Capabilities, Features, WorldCall, WorldError, WorldResult } from "./protocol.js";

/**
 * Makes a World call against a Workflow SDK World (`@workflow/world`'s
 * `World`) and answers it in the protocol's form. Calls the World has no
 * method for answer `unimplemented`, except `queue.queueBatch`, which
 * queues one message at a time without `queueBatch`, and
 * `runs.getEncryptionKey`, which answers no key without
 * `getEncryptionKeyForRun`.
 */
export declare function callWorld(world: object, call: WorldCall): Promise<{ ok: WorldResult } | { err: WorldError }>;

/**
 * Returns the protocol's `Capabilities` of a Workflow SDK World, read from
 * its `world.capabilities`: `hookRetention` and `atomicStartHook` as
 * `{active}` when the World declares them, and every other capability as a
 * boolean.
 */
export declare function capabilities(world: object): Capabilities;

/**
 * Returns the protocol's `Features` of a Workflow SDK World: the optional
 * members it has, such as `events.createBatch` for `createBatch`, and the
 * queue's maximum delay, which is the SDK's 23 hours for every World.
 */
export declare function features(world: object): Features;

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
