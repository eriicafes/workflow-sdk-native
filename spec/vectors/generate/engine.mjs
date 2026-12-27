// Generates spec/vectors/engine/resolve.json: the engine the SDK's
// `useQuickJSVm` chooses for a run, on the inputs of its vm-mode tests and
// a few more, or the error it throws.
import { writeFileSync, mkdirSync } from 'node:fs';
import { SDK, VECTORS } from './paths.mjs';
const { useQuickJSVm } = await import(`${SDK}/@workflow/core/dist/runtime/vm-mode.js`);
const OUT = `${VECTORS}/engine`;
mkdirSync(OUT, { recursive: true });

// [executionContext, WORKFLOW_VM]
const inputs = [
  [undefined, undefined],
  [undefined, ''],
  [undefined, 'node'],
  [undefined, 'quickjs'],
  [undefined, 'bogus'],
  [undefined, 'QUICKJS'],
  [undefined, 'Node'],
  [undefined, ' quickjs'],
  [undefined, 'node '],
  [{}, 'quickjs'],
  [{ workflowVm: 'quickjs' }, 'node'],
  [{ workflowVm: 'node' }, 'quickjs'],
  [{ workflowVm: 'quickjs' }, undefined],
  [{ workflowVm: 'bogus' }, undefined],
  [{ workflowVm: 'bogus' }, 'quickjs'],
  [{ workflowVm: 'node' }, 'bogus'],
  [{ workflowVm: '' }, 'quickjs'],
  [{ workflowVm: null }, 'quickjs'],
  [{ workflowVm: 5 }, undefined],
  [{ workflowVm: true }, undefined],
  [{ workflowVm: ['quickjs', null] }, undefined],
  [{ workflowVm: { a: 1 } }, undefined],
];
const cases = inputs.map(([executionContext, env]) => {
  if (env === undefined) delete process.env.WORKFLOW_VM;
  else process.env.WORKFLOW_VM = env;
  const input = { ...(executionContext ? { executionContext } : {}), ...(env !== undefined ? { env } : {}) };
  try {
    return { ...input, engine: useQuickJSVm({ executionContext }) ? 'quickjs' : 'node' };
  } catch (err) {
    if (err.name !== 'WorkflowRuntimeError') throw err;
    return { ...input, error: err.message };
  }
});
delete process.env.WORKFLOW_VM;
writeFileSync(`${OUT}/resolve.json`, JSON.stringify({
  name: "the engine of a run, from its executionContext.workflowVm, else the host's WORKFLOW_VM, else node",
  source: '@workflow/core 5.13.2 runtime/vm-mode.js useQuickJSVm; vm-mode.test.ts',
  kind: 'engine',
  cases,
}, null, 2) + '\n');
