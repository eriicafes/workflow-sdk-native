import type { Host as HostDescription } from "./protocol.js";

export type * from "./protocol.js";
export type { HostDescription };

/** The worker protocol version the packaged module and these types speak. */
export declare const PROTOCOL_VERSION: number;

/** The package holds no module: a checkout that has not built it. */
export declare class ModuleNotPackagedError extends Error {}

/** Compiles the packaged module, once. */
export declare function loadModule(): Promise<WebAssembly.Module>;

/**
 * Encodes a protocol message in CBOR, as the core reads it. Fields left
 * undefined are left out, and undefined array items written as null, as
 * JSON.stringify does.
 */
export declare function encode(message: unknown): Uint8Array;

/** Decodes a protocol message from CBOR, as the core writes it. */
export declare function decode<T = unknown>(bytes: Uint8Array): T;

/**
 * A call the core refused, with its status: 1 when the input did not
 * decode, 2 when the session refused the message, 3 when the call was out of
 * order, and 4 when the core panicked.
 */
export declare class CoreError extends Error {
  readonly status: number;
}

/**
 * A host that deliveries start on: its World, and the workflows and steps it
 * registered. An instance reads the description once, however many
 * deliveries start on it, so a program makes a Host for each description it
 * has and starts every delivery on it.
 */
export declare class Host {
  constructor(description: HostDescription);
}

/**
 * An instance of the module. Its sessions are independent, so one instance
 * runs any number of them, their calls one at a time.
 */
export declare class Instance {
  /**
   * Instantiates `module`, or the packaged module, with `node:zlib`'s zstd
   * as its zstd where the runtime has it.
   */
  static create(module?: WebAssembly.Module): Promise<Instance>;
  /** The worker protocol version the module speaks. */
  protocolVersion(): number;
  /** The size of the instance's memory in bytes, which grows and never shrinks. */
  memorySize(): number;
  /**
   * Starts a delivery on `host` from an encoded DeliveryStart; returns its
   * session and the encoded first Turn.
   */
  start(host: Host, start: Uint8Array): [Session, Uint8Array];
  /**
   * Starts a call session, a client's write decided on a Store, from an
   * encoded CallStart; returns its session and the encoded first CallNext.
   */
  startCall(start: Uint8Array): [CallSession, Uint8Array];
  /**
   * Answers an encoded PureCall, one of the core's pure functions (a
   * queue's routing, stream names and frames, run keys, the payload
   * envelope); returns the encoded PureReply.
   */
  pure(call: Uint8Array): Uint8Array;
}

/**
 * Instances shared by the sessions a process runs at once. An instance that
 * trapped, or whose memory grew large, takes no new sessions, and goes once
 * its last session gives it back.
 */
export declare class InstancePool {
  /**
   * An instance for a new session. `load` returns the module of a new
   * instance, the packaged one when it is left out.
   */
  acquire(load?: () => Promise<WebAssembly.Module>): Promise<Instance>;
  /** Gives back an instance `acquire` returned, once for each session. */
  release(instance: Instance): void;
}

/** One delivery's session. */
export declare class Session {
  /** Feeds the session an encoded Feed of answers; returns the encoded next Turn. */
  feed(feed: Uint8Array): Uint8Array;
  /** Answers a Command the workflow sent; returns the encoded CommandReply. */
  command(command: Uint8Array): Uint8Array;
  /** Answers a StepCommand a running step sent; returns the encoded CommandReply. */
  stepCommand(command: Uint8Array): Uint8Array;
  /** Releases the session. */
  free(): void;
}

/** One call session: a client's write decided on a Store. */
export declare class CallSession {
  /** Answers a read or a commit with an encoded StoreAnswer; returns the encoded CallNext. */
  send(answer: Uint8Array): Uint8Array;
  /** Releases the session. */
  free(): void;
}
