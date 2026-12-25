import type { Capabilities, WorldCall, WorldError, WorldResult } from "./protocol.js";

/**
 * The furthest ahead the Workflow SDK queues a timer on every World: 23
 * hours. A later wait is reached in hops of it.
 */
export declare const MAX_QUEUE_DELAY_MS: number;

/**
 * Describes a Workflow SDK World for `DeliveryStart`: its `capabilities` as
 * it declares them, its methods by their dotted names, the furthest ahead
 * its queue takes a message, and the environment it writes in.
 */
export declare function describeWorld(world: object): {
  capabilities?: Capabilities | object;
  methods: string[];
  maxQueueDelayMs: number;
  environment?: string;
};

/**
 * Reads the execution limits the Workflow SDK reads from the environment in
 * `wait-continuation.ts`, `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS` and
 * `WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS`, as `DeliveryStart.limits`
 * fields, leaving out those unset or invalid.
 */
export declare function limits(env?: Record<string, string | undefined>): {
  waitContinuationMaxDelay?: number;
  nearElapsedWaitThreshold?: number;
};

/**
 * Lists a World's methods by their dotted names, as `events.createBatch`:
 * its own and those of the objects it holds, such as `runs` and `events`.
 */
export declare function methods(world: object): string[];

/**
 * Makes a World call against a Workflow SDK World (`@workflow/world`'s
 * `World`) and answers it with the World's values as they are, which the
 * core reads. Calls the World has no method for answer `unimplemented`,
 * except `queue.queueBatch`, which queues one message at a time without
 * `queueBatch`, and `runs.getEncryptionKey`, which answers no key without
 * `getEncryptionKeyForRun`.
 */
export declare function callWorld(world: object, call: WorldCall): Promise<{ ok: WorldResult } | { err: WorldError }>;

/** Converts an error a World threw to the protocol's `WorldError`. */
export declare function worldError(error: unknown): WorldError;
