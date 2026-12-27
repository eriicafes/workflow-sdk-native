import type { Capabilities, WorldCall, WorldError, WorldResult } from "./protocol.js";

/**
 * Describes a Workflow SDK World for `DeliveryStart`: its `capabilities` as
 * it declares them, the spec version it declares, its methods by their
 * dotted names, and the environment it writes in. It declares no queue limit, as the SDK's Worlds declare
 * none.
 */
export declare function describeWorld(world: object): {
  capabilities?: Capabilities | object;
  specVersion?: number;
  methods: string[];
  environment?: string;
};

/**
 * Reads the execution limits the Workflow SDK reads from the environment,
 * such as `WORKFLOW_MAX_INLINE_STEPS`, as `DeliveryStart.limits` fields,
 * leaving out those unset or invalid. `world.mjs` lists the variables.
 */
export declare function limits(env?: Record<string, string | undefined>): {
  maxInlineSteps?: number;
  maxInlineStepsDuration?: number;
  inlineStepDeadlineMargin?: number;
  replayTimeout?: number;
  maxEvents?: number;
  maxDeliveries?: number;
  deploymentMismatchMaxRetries?: number;
  rateWait?: number;
  waitContinuationMaxDelay?: number;
  nearElapsedWaitThreshold?: number;
  orchestratorPollInterval?: number;
  orchestratorFeedPollInterval?: number;
  replayDivergenceMaxRetries?: number;
  replayTimeoutMaxRetries?: number;
  orchestratorLinger?: number;
  orchestratorHookLinger?: number;
  orchestratorWaitLinger?: number;
  orchestratorReadTimeout?: number;
  repeatedStepWarningThreshold?: number;
  retryExhaustionWarningThreshold?: number;
  runAheadDepth?: number;
  allowSpeculativeDecisions?: number;
};

/**
 * Reads the runtime optimizations the Workflow SDK reads from the
 * environment, `WORKFLOW_TURBO`, `WORKFLOW_OPTIMISTIC_INLINE_START`,
 * `WORKFLOW_OPTIMISTIC_BACKGROUND_START` and `WORKFLOW_RETAINED_VM`, as `DeliveryStart.optimizations`
 * fields, leaving out those that keep the SDK's default.
 */
export declare function optimizations(env?: Record<string, string | undefined>): {
  turbo?: false;
  optimisticInlineStart?: false;
  optimisticBackgroundStart?: true;
  retainedWorkflow?: false;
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
 * `getEncryptionKeyForRun`. `onError` gets the error the World threw and
 * the `WorldError` the core gets, so a host can rethrow the World's own
 * error when the delivery fails on it. `signal` aborts a read of a run's log.
 */
export declare function callWorld(
  world: object,
  call: WorldCall,
  onError?: (thrown: unknown, err: WorldError) => void,
  signal?: AbortSignal,
): Promise<{ ok: WorldResult } | { err: WorldError }>;

/** Converts an error a World threw to the protocol's `WorldError`. */
export declare function worldError(error: unknown): WorldError;
