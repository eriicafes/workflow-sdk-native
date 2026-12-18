// Reads the packaged module from disk: Node, Bun and Deno.
import { readFile } from "node:fs/promises";

export async function readModule() {
  let bytes;
  try {
    bytes = await readFile(new URL("../core.wasm", import.meta.url));
  } catch (error) {
    if (error.code === "ENOENT") return undefined;
    throw error;
  }
  return WebAssembly.compile(bytes);
}
