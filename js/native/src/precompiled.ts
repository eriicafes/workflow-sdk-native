import { precompiledModule as module } from "#precompiled";

/**
 * The packaged module as workerd and edge runtimes compile it when they
 * deploy, since they can't compile one from bytes. Undefined in every other
 * runtime.
 */
export const precompiledModule: WebAssembly.Module | undefined = module;
