export type * from "./protocol.js";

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

/** An instance of the module, running one delivery at a time. */
export declare class Instance {
  /**
   * Instantiates `module`, or the packaged module, with `node:zlib`'s zstd
   * as its zstd where the runtime has it.
   */
  static create(module?: WebAssembly.Module): Promise<Instance>;
  /** The worker protocol version the module speaks. */
  protocolVersion(): number;
  /**
   * Starts a delivery from an encoded DeliveryStart; returns its session and
   * the encoded first Turn.
   */
  start(start: Uint8Array): [Session, Uint8Array];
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
