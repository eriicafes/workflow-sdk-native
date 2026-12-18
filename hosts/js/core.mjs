// A minimal loader of the core's wasm module, for any JavaScript runtime
// with WebAssembly. The module has no imports; messages cross as bytes in
// CBOR (format 0) or JSON (format 1).

export const CBOR = 0;
export const JSON_FORMAT = 1;

export class CoreError extends Error {
  constructor(status, message) {
    super(`core status ${status}: ${message}`);
    this.status = status;
  }
}

// An instance of the module. Not safe to share between concurrent
// deliveries.
export class Instance {
  static async create(module) {
    const instance = await WebAssembly.instantiate(module, {});
    return new Instance(instance.exports);
  }

  constructor(exports) {
    this.exports = exports;
    this.input = 0;
    this.inputCap = 0;
  }

  // Starts a delivery from an encoded DeliveryStart; returns the session
  // and the encoded first Next.
  start(bytes, format = CBOR) {
    const handle = this.exports.wfn_delivery_new(format);
    if (handle === 0) throw new Error("the core refused the format");
    const session = new Session(this, handle);
    try {
      return [session, session.call(this.exports.wfn_delivery_start, bytes)];
    } catch (error) {
      session.free();
      throw error;
    }
  }

  // Copies bytes into the module's input buffer, growing it as needed.
  write(bytes) {
    if (bytes.length > this.inputCap) {
      if (this.input) this.exports.wfn_free(this.input, this.inputCap);
      this.inputCap = Math.max(bytes.length, 4096);
      this.input = this.exports.wfn_alloc(this.inputCap);
    }
    new Uint8Array(this.exports.memory.buffer, this.input, bytes.length).set(bytes);
    return this.input;
  }
}

export class Session {
  constructor(instance, handle) {
    this.instance = instance;
    this.handle = handle;
  }

  // Answers the machine with an encoded HostMessage; returns the encoded
  // Next.
  send(bytes) {
    return this.call(this.instance.exports.wfn_delivery_send, bytes);
  }

  // Answers a Command the workflow sent with its encoded CommandReply.
  command(bytes) {
    return this.call(this.instance.exports.wfn_delivery_command, bytes);
  }

  // Answers a StepCommand a running step sent with its encoded
  // CommandReply.
  stepCommand(bytes) {
    return this.call(this.instance.exports.wfn_delivery_step_command, bytes);
  }

  free() {
    this.instance.exports.wfn_delivery_free(this.handle);
  }

  call(fn, bytes) {
    const exports = this.instance.exports;
    const pointer = this.instance.write(bytes);
    const status = fn(this.handle, pointer, bytes.length);
    const output = new Uint8Array(
      exports.memory.buffer,
      exports.wfn_delivery_output(this.handle),
      exports.wfn_delivery_output_len(this.handle),
    ).slice();
    if (status !== 0) throw new CoreError(status, new TextDecoder().decode(output));
    return output;
  }
}
