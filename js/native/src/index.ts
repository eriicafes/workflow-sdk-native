// The Workflow SDK native core for JavaScript: instances of its WebAssembly
// module, and the worker protocol's CBOR codec. See spec/worker-protocol.md
// for the messages. The module is the caller's to load, so a bundler that
// follows this file emits no copy of it.
import { Decoder, Encoder, type Options } from "cbor-x";
import type { Host as HostDescription } from "./protocol.js";

export type * from "./protocol.js";
export type { HostDescription };

/** The worker protocol version the packaged module and these types speak. */
export const PROTOCOL_VERSION: number = 0;

const encoder = new Encoder({ useRecords: false, tagUint8Array: false });
const decoder = new Decoder({ useRecords: false, mapsAsObjects: true, int64AsNumber: true } as Options);

/**
 * Encodes a protocol message in CBOR, as the core reads it. Fields left
 * undefined are left out, and undefined array items written as null, as
 * JSON.stringify does.
 */
export function encode(message: unknown): Uint8Array {
  return encoder.encode(message);
}

/**
 * A host that deliveries start on: its World, and the workflows and steps it
 * registered. An instance reads the description once, however many
 * deliveries start on it, so a program makes a Host for each description it
 * has and starts every delivery on it.
 */
export class Host {
  /** @internal */
  readonly encoded: Uint8Array;

  /** `description` is the protocol's `Host` message. */
  constructor(description: HostDescription) {
    this.encoded = encode(description);
  }
}

// How many hosts an instance keeps: a process has one or two, and one more
// for each World and registry it serves.
const MAX_HOSTS = 8;

/** Decodes a protocol message from CBOR, as the core writes it. */
export function decode<T = unknown>(bytes: Uint8Array): T {
  return decoder.decode(bytes);
}

/**
 * A call the core refused, with its status: 1 when the input did not
 * decode, 2 when the session refused the message, 3 when the call was out of
 * order, and 4 when the core panicked.
 */
export class CoreError extends Error {
  readonly status: number;

  constructor(status: number, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "CoreError";
    this.status = status;
  }
}

/** The functions the module exports (crates/ffi), as a session calls them. */
type Exports = {
  memory: WebAssembly.Memory;
  wdk_alloc(size: number): number;
  wdk_free(pointer: number, size: number): void;
  wdk_protocol_version(): number;
  wdk_panic_message?(): bigint;
  wdk_host_new(format: number): number;
  wdk_host_describe: Call;
  wdk_host_free(handle: number): void;
  wdk_delivery_new(format: number): number;
  wdk_delivery_start: Call;
  wdk_delivery_feed: Call;
  wdk_delivery_command: Call;
  wdk_delivery_step_command: Call;
  wdk_delivery_free(handle: number): void;
  wdk_call_new(format: number): number;
  wdk_call_start: Call;
  wdk_call_send: Call;
  wdk_call_free(handle: number): void;
  wdk_pure_new(format: number): number;
  wdk_pure_call: Call;
};

// A call on a handle: its own arguments, then the input's address and length.
type Call = (handle: number, ...args: number[]) => bigint;

// What a call is made on.
type Callee = { instance: Instance; handle: number; trapped?: boolean };

/**
 * An instance of the module. Its sessions are independent, so one instance
 * runs any number of them, their calls one at a time.
 */
export class Instance {
  /**
   * Instantiates `module` with `node:zlib`'s zstd as its zstd where the
   * runtime has it.
   */
  static async create(module: WebAssembly.Module): Promise<Instance> {
    let exports: Exports;
    const instance = await WebAssembly.instantiate(module, {
      wfn: zstdImports(() => exports),
    });
    exports = instance.exports as unknown as Exports;
    return new Instance(exports);
  }

  /** @internal */
  exports: Exports;
  /**
   * The handles of the hosts the module holds, the one used longest ago
   * first.
   *
   * @internal
   */
  readonly hosts: Map<Host, number> = new Map();
  /**
   * The trap that left the instance's memory in doubt.
   *
   * @internal
   */
  trap: unknown = undefined;
  /**
   * Whether a call into the instance trapped.
   *
   * @internal
   */
  trapped: boolean = false;
  private input = 0;
  private inputCap = 0;
  private pureSession: Callee | undefined;

  /** @internal */
  constructor(exports: Exports) {
    this.exports = exports;
  }

  /** The size of the instance's memory in bytes, which grows and never shrinks. */
  memorySize(): number {
    return this.exports.memory.buffer.byteLength;
  }

  /** The worker protocol version the module speaks. */
  protocolVersion(): number {
    return this.exports.wdk_protocol_version();
  }

  /**
   * Starts a delivery on `host` from an encoded DeliveryStart; returns its
   * session and the encoded first Turn.
   */
  start(host: Host, start: Uint8Array): [Session, Uint8Array] {
    const described = this.host(host);
    const handle = this.exports.wdk_delivery_new(0);
    if (handle === 0) throw new Error("internal error: the core module does not support CBOR");
    const session = new Session(this, handle);
    try {
      return [session, session.call(this.exports.wdk_delivery_start, start, described)];
    } catch (error) {
      session.free();
      throw error;
    }
  }

  // The handle of `host` in the module, which it is described to on its
  // first use. The deliveries started on a host go on when it is freed.
  private host(host: Host): number {
    let handle = this.hosts.get(host);
    if (handle === undefined) {
      handle = this.exports.wdk_host_new(0);
      if (handle === 0) throw new Error("internal error: the core module does not support CBOR");
      const described: Callee = { instance: this, handle };
      try {
        call(described, this.exports.wdk_host_describe, host.encoded);
      } catch (error) {
        if (!described.trapped) this.exports.wdk_host_free(handle);
        throw error;
      }
      if (this.hosts.size === MAX_HOSTS) {
        const [oldest, freed] = this.hosts.entries().next().value!;
        this.hosts.delete(oldest);
        this.exports.wdk_host_free(freed);
      }
    } else {
      this.hosts.delete(host);
    }
    this.hosts.set(host, handle);
    return handle;
  }

  /**
   * Starts a call session, a client's write decided on a Store, from an
   * encoded CallStart; returns its session and the encoded first CallNext.
   */
  startCall(start: Uint8Array): [CallSession, Uint8Array] {
    const handle = this.exports.wdk_call_new(0);
    if (handle === 0) throw new Error("internal error: the core module does not support CBOR");
    const session = new CallSession(this, handle);
    try {
      return [session, session.call(this.exports.wdk_call_start, start)];
    } catch (error) {
      session.free();
      throw error;
    }
  }

  /**
   * Answers an encoded PureCall, one of the core's pure functions (a
   * queue's routing, stream names and frames, run keys, the payload
   * envelope); returns the encoded PureReply.
   */
  pure(bytes: Uint8Array): Uint8Array {
    if (!this.pureSession) {
      const handle = this.exports.wdk_pure_new(0);
      if (handle === 0) throw new Error("internal error: the core module does not support CBOR");
      this.pureSession = { instance: this, handle };
    }
    return call(this.pureSession, this.exports.wdk_pure_call, bytes);
  }

  /**
   * Copies bytes into the module's input buffer, growing it as needed.
   *
   * @internal
   */
  write(bytes: Uint8Array): number {
    if (bytes.length > this.inputCap) {
      if (this.input) this.exports.wdk_free(this.input, this.inputCap);
      this.inputCap = Math.max(bytes.length, 4096);
      this.input = this.exports.wdk_alloc(this.inputCap);
    }
    new Uint8Array(this.exports.memory.buffer, this.input, bytes.length).set(bytes);
    return this.input;
  }
}

// The most sessions an instance of a pool runs at once: a trap that is not a
// panic fails them all.
const MAX_SESSIONS = 64;

// The largest memory an instance takes new sessions at.
const LARGE_INSTANCE_BYTES = 16 << 20;

type PoolEntry = { sessions: number; instance: Promise<Instance> };

/**
 * Instances shared by the sessions a process runs at once. A session takes
 * one with `acquire` and gives it back with `release`. An instance that
 * trapped, or whose memory grew large, takes no new sessions, and goes once
 * its last session gives it back.
 */
export class InstancePool {
  // The instances that take new sessions, each with how many it runs.
  private open: PoolEntry[] = [];
  private held: Map<Instance, PoolEntry> = new Map();

  /**
   * An instance for a new session. `load` returns the module of a new
   * instance.
   */
  async acquire(load: () => Promise<WebAssembly.Module>): Promise<Instance> {
    let entry = this.open.find((entry) => entry.sessions < MAX_SESSIONS);
    if (!entry) {
      entry = { sessions: 0, instance: create(load) };
      this.open.push(entry);
    }
    entry.sessions++;
    try {
      const instance = await entry.instance;
      this.held.set(instance, entry);
      return instance;
    } catch (error) {
      this.close(entry);
      throw error;
    }
  }

  /** Gives back an instance `acquire` returned, once for each session. */
  release(instance: Instance): void {
    const entry = this.held.get(instance);
    if (!entry) return;
    entry.sessions--;
    if (instance.trapped || instance.memorySize() > LARGE_INSTANCE_BYTES) this.close(entry);
    // One instance is enough for a process with nothing to run.
    else if (entry.sessions === 0 && this.open.length > 1) this.close(entry);
    if (entry.sessions === 0 && !this.open.includes(entry)) this.held.delete(instance);
  }

  private close(entry: PoolEntry): void {
    const index = this.open.indexOf(entry);
    if (index >= 0) this.open.splice(index, 1);
  }
}

async function create(load: () => Promise<WebAssembly.Module>): Promise<Instance> {
  return Instance.create(await load());
}

/** One delivery's session. */
export class Session {
  /** @internal */
  readonly instance: Instance;
  /** @internal */
  handle: number;
  /** @internal */
  trapped?: boolean;

  /** @internal */
  constructor(instance: Instance, handle: number) {
    this.instance = instance;
    this.handle = handle;
  }

  /** Feeds the session an encoded Feed of answers; returns the encoded next Turn. */
  feed(bytes: Uint8Array): Uint8Array {
    return this.call(this.instance.exports.wdk_delivery_feed, bytes);
  }

  /** Answers a Command the workflow sent; returns the encoded CommandReply. */
  command(bytes: Uint8Array): Uint8Array {
    return this.call(this.instance.exports.wdk_delivery_command, bytes);
  }

  /** Answers a StepCommand a running step sent; returns the encoded CommandReply. */
  stepCommand(bytes: Uint8Array): Uint8Array {
    return this.call(this.instance.exports.wdk_delivery_step_command, bytes);
  }

  /** Releases the session. One whose call trapped stays in the instance. */
  free(): void {
    if (this.handle !== 0 && !this.trapped) this.instance.exports.wdk_delivery_free(this.handle);
    this.handle = 0;
  }

  /** @internal */
  call(fn: Call, bytes: Uint8Array, ...args: number[]): Uint8Array {
    return call(this, fn, bytes, ...args);
  }
}

/** One call session: a client's write decided on a Store. */
export class CallSession {
  /** @internal */
  readonly instance: Instance;
  /** @internal */
  handle: number;
  /** @internal */
  trapped?: boolean;

  /** @internal */
  constructor(instance: Instance, handle: number) {
    this.instance = instance;
    this.handle = handle;
  }

  /** Answers a read or a commit with an encoded TransactionAnswer; returns the encoded CallNext. */
  send(bytes: Uint8Array): Uint8Array {
    return this.call(this.instance.exports.wdk_call_send, bytes);
  }

  /** Releases the session. One whose call trapped stays in the instance. */
  free(): void {
    if (this.handle !== 0 && !this.trapped) this.instance.exports.wdk_call_free(this.handle);
    this.handle = 0;
  }

  /** @internal */
  call(fn: Call, bytes: Uint8Array): Uint8Array {
    return call(this, fn, bytes);
  }
}

// node:zlib, where the runtime has its zstd: Node from 22.15, Bun and Deno.
// It is resolved without a static import, so bundles for workerd and
// browsers load without it.
const zlib: typeof import("node:zlib") | undefined = (() => {
  try {
    const zlib = globalThis.process?.getBuiltinModule?.("node:zlib");
    return typeof zlib?.zstdCompressSync === "function" && typeof zlib.zstdDecompressSync === "function"
      ? zlib
      : undefined;
  } catch {
    return undefined;
  }
})();

// Level 3, as the Workflow SDK compresses payloads.
const zstdOptions = zlib && { params: { [zlib.constants.ZSTD_c_compressionLevel]: 3 } };

// The zstd the module imports (crates/ffi/src/host_zstd.rs): node:zlib's.
// Without it the imports answer -1, and the module compresses payloads with
// gzip, as the Workflow SDK does where its runtime has no zstd, and opens
// zstd payloads with its own decoder.
function zstdImports(exports: () => Exports) {
  // Copies bytes into memory the module allocates, and stores its address
  // at out.
  function give(bytes: Uint8Array, out: number) {
    const length = bytes.length;
    if (length > 0) {
      const { wdk_alloc, memory } = exports();
      const pointer = wdk_alloc(length) >>> 0;
      new Uint8Array(memory.buffer, pointer, length).set(bytes);
      new DataView(memory.buffer).setUint32(out >>> 0, pointer, true);
    }
    return length;
  }
  function view(data: number, length: number) {
    return new Uint8Array(exports().memory.buffer, data >>> 0, length >>> 0);
  }
  return {
    zstd_compress(data: number, length: number, out: number) {
      if (!zlib) return -1;
      try {
        return give(zlib.zstdCompressSync(view(data, length), zstdOptions), out);
      } catch {
        return -1;
      }
    },
    zstd_decompress(data: number, length: number, max: number, out: number) {
      if (!zlib) return -1;
      let bytes: Uint8Array;
      try {
        bytes = zlib.zstdDecompressSync(view(data, length), { maxOutputLength: max >>> 0 });
      } catch (error) {
        return (error as NodeJS.ErrnoException | undefined)?.code === "ERR_BUFFER_TOO_LARGE" ? -3 : -2;
      }
      return give(bytes, out);
    },
  };
}

// Calls a session's fn with bytes as its input, and returns a copy of its
// reply. fn returns where its output is, the address in the low 32 bits and
// the length in the high 32: a status byte, then the reply or the error.
function call(session: Callee, fn: Call, bytes: Uint8Array, ...args: number[]): Uint8Array {
  const { instance } = session;
  // Its memory may be another session's by now.
  if (session.handle === 0) throw new CoreError(STATUS_MISUSE, "the session was released");
  if (instance.trap) throw new Error("internal error: another session's call trapped the core", { cause: instance.trap });
  let output: bigint;
  try {
    output = fn(session.handle, ...args, instance.write(bytes), bytes.length);
  } catch (error) {
    session.trapped = true;
    instance.trapped = true;
    const message = panicMessage(instance.exports);
    // A panic leaves the other sessions as they were. After any other trap,
    // such as a stack that ran out, none is trusted.
    if (message) throw new CoreError(STATUS_PANIC, message, { cause: error });
    instance.trap = error;
    throw error;
  }
  const memory = new Uint8Array(session.instance.exports.memory.buffer);
  const start = Number(output & 0xffffffffn);
  const end = start + Number(output >> 32n);
  const status = memory[start];
  const reply = memory.slice(start + 1, end);
  if (status !== 0) throw new CoreError(status, new TextDecoder().decode(reply));
  return reply;
}

// The status of a call made out of order.
const STATUS_MISUSE = 3;

// The status of a call the core panicked in.
const STATUS_PANIC = 4;

// The message of the panic the module trapped on, or "" when it did not
// panic.
function panicMessage(exports: Exports): string {
  if (!exports.wdk_panic_message) return "";
  const output = exports.wdk_panic_message();
  const start = Number(output & 0xffffffffn);
  const bytes = new Uint8Array(exports.memory.buffer, start, Number(output >> 32n));
  return new TextDecoder().decode(bytes);
}
