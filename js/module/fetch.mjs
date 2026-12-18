// Fetches the packaged module beside this file: browsers and bundlers that
// emit .wasm assets.
export async function readModule() {
  const response = await fetch(new URL("../core.wasm", import.meta.url));
  if (response.status === 404) return undefined;
  if (!response.ok) throw new Error(`fetch the core module: ${response.status}`);
  if (WebAssembly.compileStreaming && response.headers.get("content-type") === "application/wasm") {
    return WebAssembly.compileStreaming(response);
  }
  return WebAssembly.compile(await response.arrayBuffer());
}
