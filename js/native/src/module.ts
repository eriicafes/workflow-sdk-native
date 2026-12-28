// Loads the packaged module, however the runtime does. A bundler that follows
// this file emits the module, or leaves it to the runtime.
import { readModule } from "#module";

/** The package holds no module: a checkout that has not built it. */
export class ModuleNotPackagedError extends Error {
  constructor() {
    super("the native core module is not built");
    this.name = "ModuleNotPackagedError";
  }
}

let compiled: Promise<WebAssembly.Module> | undefined;

/** Compiles the packaged module, once. A failed load is tried again. */
export function loadModule(): Promise<WebAssembly.Module> {
  if (!compiled) {
    compiled = (readModule() as Promise<WebAssembly.Module | undefined>).then((module) => {
      if (!module) throw new ModuleNotPackagedError();
      return module;
    });
    compiled.catch(() => {
      compiled = undefined;
    });
  }
  return compiled;
}
