/** The package holds no module: a checkout that has not built it. */
export declare class ModuleNotPackagedError extends Error {}

/** Compiles the packaged module, once. A failed load is tried again. */
export declare function loadModule(): Promise<WebAssembly.Module>;
