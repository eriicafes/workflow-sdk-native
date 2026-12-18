// Where the generators read the SDK and write the vectors.
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

/** This package's node_modules, holding the pinned SDK packages. */
export const SDK = fileURLToPath(new URL('./node_modules', import.meta.url));
/** spec/vectors. */
export const VECTORS = fileURLToPath(new URL('..', import.meta.url));
/** require() from this package, for the SDK's CommonJS dependencies. */
export const require = createRequire(`${SDK}/x.js`);
