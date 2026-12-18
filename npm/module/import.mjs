// Imports the packaged module as a WebAssembly.Module: workerd and edge
// runtimes, whose bundlers compile .wasm imports.
import module from "../core.wasm";

export async function readModule() {
  return module;
}
