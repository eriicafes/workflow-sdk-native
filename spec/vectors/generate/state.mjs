// Generates spec/vectors/state with the SDK's state references: each vector
// runs a scenario against the SDK's `StateContext`s through the SDK's own
// serialization functions, recording every payload a host hands the core and
// what the SDK writes or reads for it.
import { writeFileSync, mkdirSync, readdirSync, unlinkSync } from 'node:fs';
import { SDK, VECTORS } from './paths.mjs';
import * as devalue from 'devalue';
const ser = await import(`${SDK}/@workflow/core/dist/serialization.js`);
const refs = await import(`${SDK}/@workflow/core/dist/serialization/state-refs.js`);
const { devalueCodec } = await import(`${SDK}/@workflow/core/dist/serialization/codec-devalue.js`);
const { getCommonReducers, getCommonRevivers } = await import(`${SDK}/@workflow/core/dist/serialization/reducers/common.js`);
const SOURCE = '@workflow/core 5.13.2 and devalue 6.0.4';
const OUT = `${VECTORS}/state`;
mkdirSync(OUT, { recursive: true });
for (const f of readdirSync(OUT)) unlinkSync(`${OUT}/${f}`);

const enc = new TextEncoder();
const dec = new TextDecoder();
const RUN = 'wrun_01JSTATEREFS0000000000000';

/** A value as a host hands it to the core: devalue text without records. */
const plain = (value) => dec.decode(devalueCodec.serialize(value, 'step', { stateContext: refs.StateContext.standalone() }));
/** Payload bytes without the format prefix. */
const text = (bytes) => {
  const { format, payload } = ser.decodeFormatPrefix(bytes);
  if (format !== 'devl') throw new Error(`unexpected format ${format}`);
  return dec.decode(payload);
};
const devl = (s) => ser.encodeWithFormatPrefix('devl', enc.encode(s));
const deepFreeze = (value) => {
  if (value !== null && typeof value === 'object' && !Object.isFrozen(value)) {
    if (Array.isArray(value) || Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null) {
      Object.freeze(value);
      for (const key of Object.keys(value)) deepFreeze(value[key]);
    } else if (value instanceof Map) {
      for (const [k, v] of value) {
        deepFreeze(k);
        deepFreeze(v);
      }
    } else if (value instanceof Set) {
      for (const v of value) deepFreeze(v);
    }
  }
  return value;
};
/**
 * The objects of a value by the index devalue writes each at: devalue gives
 * an index to each thing it writes, then calls the reducers on it, so the
 * first reducer sees the things in index order.
 */
const indexes = (value) => {
  const things = [];
  const spy = (thing) => {
    things.push(thing);
    return false;
  };
  const text = devalue.stringify(value, { Spy: spy, ...getCommonReducers(globalThis) });
  if (text !== plain(value)) throw new Error('the spied text is not the plain text');
  const out = new Map();
  things.forEach((thing, index) => {
    if (thing !== null && typeof thing === 'object') out.set(index, thing);
  });
  return out;
};

/**
 * Each object a read hands the workflow gets a label, the first time it is
 * read: `<op>:<index>`. A vector records the labels of the objects each
 * read hands over and each write holds, by their index in the op's text,
 * so a runner knows which objects are the same.
 */
const labelled = new WeakMap();
const labelsOf = (value, op) => {
  const out = {};
  for (const [index, thing] of indexes(value)) {
    if (op !== undefined && !labelled.has(thing)) labelled.set(thing, `${op}:${index}`);
    if (labelled.has(thing)) out[index] = labelled.get(thing);
  }
  return Object.keys(out).length > 0 ? out : undefined;
};

/**
 * What a write's vector records of the objects it holds: their labels, and
 * the indexes of those frozen, which a host marks frozen.
 */
const marksOf = (value) => {
  const frozen = [];
  for (const [index, thing] of indexes(value)) {
    if ((Array.isArray(thing) || Object.getPrototypeOf(thing) === Object.prototype || Object.getPrototypeOf(thing) === null) && Object.isFrozen(thing))
      frozen.push(index);
  }
  return { labels: labelsOf(value), ...(frozen.length > 0 ? { frozen } : {}) };
};

/** What a read hands the host: the value without the step input's marker. */
const readBack = (value) => {
  if (value !== null && typeof value === 'object' && value[refs.STATE_REFS_FIELD] === 1) {
    const { [refs.STATE_REFS_FIELD]: _, ...rest } = value;
    return rest;
  }
  return value;
};

/**
 * Writes a run of 64 or more of one character in a vector's strings as
 * `\u0000`, the character, the run's length in characters and `\u0000`, so
 * the vectors of large values stay small. Devalue text never holds a NUL.
 */
const squeeze = (_key, value) =>
  typeof value === 'string' ? value.replace(/(.)\1{63,}/gsu, (run, c) => `\u0000${c}${[...run].length}\u0000`) : value;

/**
 * A scenario: named contexts and the operations on them, recorded as the
 * vector's `ops`. Ids are `v1`, `v2`, ... in allocation order.
 */
class Scenario {
  constructor(file, name) {
    this.file = file;
    this.name = name;
    this.ops = [];
    let n = 0;
    this.allocate = () => `v${++n}`;
    this.contexts = new Map();
  }
  context(name, { recovered = false } = {}) {
    const context = new refs.StateContext(this.allocate);
    if (recovered) context.writesSourceRefs = false;
    this.contexts.set(name, [context]);
    this.ops.push({ op: 'context', context: name, ...(recovered ? { writesSourceRefs: false } : {}) });
  }
  top(name) {
    const stack = this.contexts.get(name);
    return stack[stack.length - 1];
  }
  /** Registers a hook payload or the run input as replay reads it. */
  source(name, id, value) {
    const t = plain(value);
    refs.registerStateSource(this.bind(name), id, devalueCodec.deserialize(enc.encode(t), 'workflow', { stateContext: refs.StateContext.standalone() }));
    this.ops.push({ op: 'source', context: name, id, text: t });
  }
  /** Reads a payload of the log into a recovered context, as recovery does. */
  ingest(name, t, source) {
    this.top(name).ingest(enc.encode(t), getCommonRevivers(globalThis), source);
    this.ops.push({ op: 'ingest', context: name, text: t, ...(source ? { source } : {}) });
  }
  bind(name) {
    refs.bindStateContext(globalThis, this.top(name));
    return globalThis;
  }
  /** The workflow writes a step's input. */
  async writeInput(name, value, { tracked = true } = {}) {
    // The workflow passes its state; the invocation around it is the SDK's own.
    if (tracked) for (const arg of value.args) deepFreeze(arg);
    const t = plain(value);
    const marks = marksOf(value);
    const bytes = await ser.dehydrateStepArguments(value, RUN, undefined, this.bind(name));
    const out = text(bytes);
    this.ops.push({ op: 'write', context: name, input: true, tracked, text: t, ...marks, expect: out === t ? null : out });
    return out;
  }
  /** The step reads its input, and opens the layer its output is written in. */
  async readInput(name, t) {
    const result = await ser.hydrateStepArguments(devl(t), RUN, undefined, [], globalThis, {}, undefined, undefined, undefined, this.top(name));
    this.contexts.get(name).push(refs.stateContextForData(result));
    const value = readBack(result);
    const back = plain(value);
    const labels = labelsOf(value, this.ops.length);
    this.ops.push({ op: 'readInput', context: name, text: t, labels, expect: back === t ? null : back });
    return result;
  }
  /** The step writes its output in the layer `readInput` opened, then drops it. */
  async writeOutput(name, value, { tracked = true } = {}) {
    if (tracked) deepFreeze(value);
    const t = plain(value);
    const marks = marksOf(value);
    const stack = this.contexts.get(name);
    const layer = stack.pop();
    const bytes = await ser.dehydrateStepReturnValue(value, RUN, undefined, [], globalThis, false, false, false, undefined, [], false, layer);
    const out = text(bytes);
    this.ops.push({ op: 'write', context: name, input: false, tracked, step: true, text: t, ...marks, expect: out === t ? null : out });
    return out;
  }
  /** Writes a value straight into a context, as a step layer that is kept would. */
  async writeKept(name, value, { tracked = true } = {}) {
    if (tracked) deepFreeze(value);
    const t = plain(value);
    const marks = marksOf(value);
    const out = dec.decode(devalueCodec.serialize(value, 'step', { stateContext: this.top(name) }));
    this.ops.push({ op: 'write', context: name, input: false, tracked, text: t, ...marks, expect: out === t ? null : out });
    return out;
  }
  /** Replay reads a step's output. */
  async readOutput(name, t) {
    this.bind(name);
    const value = await ser.hydrateStepReturnValue(devl(t), RUN, undefined, globalThis);
    const back = plain(readBack(value));
    const labels = labelsOf(readBack(value), this.ops.length);
    this.ops.push({ op: 'read', context: name, text: t, labels, expect: back === t ? null : back });
    return value;
  }
  /** A read the SDK refuses. */
  async readFails(name, t, input) {
    this.bind(name);
    let error;
    try {
      if (input) await ser.hydrateStepArguments(devl(t), RUN, undefined, [], globalThis, {}, undefined, undefined, undefined, this.top(name));
      else await ser.hydrateStepReturnValue(devl(t), RUN, undefined, globalThis);
    } catch (e) {
      error = e;
      while (error?.cause && !(error instanceof refs.WorkflowStateMissingError) && !/workflow state|state source/.test(error.message)) error = error.cause;
    }
    if (!error) throw new Error(`${this.name}: read did not fail`);
    this.ops.push({ op: 'readFails', context: name, text: t, input, missing: error instanceof refs.WorkflowStateMissingError, error: error.message });
  }
  needsRecovery(name, t) {
    this.ops.push({ op: 'needsRecovery', context: name, text: t, expect: this.top(name).needsRecovery(enc.encode(t)) });
  }
  write({ compact = false } = {}) {
    const json = JSON.stringify({ name: this.name, source: SOURCE, ops: this.ops }, squeeze, compact ? undefined : 2);
    writeFileSync(`${OUT}/${this.file}.json`, json + '\n');
  }
}

/** A run whose steps run inline: each step's input is read with replay's context. */
async function inlineRun(s, steps, initial) {
  s.context('replay');
  let state = initial;
  for (const step of steps) {
    const input = await s.writeInput('replay', { args: [state], closureVars: { label: 'x' } });
    const read = await s.readInput('replay', input);
    const output = await s.writeOutput('replay', step(read.args[0]));
    state = await s.readOutput('replay', output);
  }
  return state;
}

const line = (i) => `line ${i} `.repeat(3);

{
  const s = new Scenario('inline-chain', 'state built step by step, read back by replay');
  await inlineRun(
    s,
    [
      () => ({ items: [], meta: { owner: 'ada', created: new Date(0) } }),
      (st) => ({ ...st, items: [...st.items, { id: 1, text: line(1) }] }),
      (st) => ({ ...st, items: [...st.items, { id: 2, text: line(2) }] }),
      (st) => ({ ...st, meta: { ...st.meta, owner: 'grace' } }),
      (st) => ({ ...st, items: st.items.filter((item) => item.id !== 1) }),
      (st) => ({ meta: st.meta, items: st.items, tags: new Map([['a', 1]]) }),
      (st) => ({ ...st }),
      (st) => ({ ...st, items: [] }),
    ],
    undefined,
  );
  s.write();
}

{
  const s = new Scenario('recovered-step', 'a step whose input is read with a context rebuilt from the log');
  s.context('replay');
  const hook = { note: 'h'.repeat(200) };
  s.source('replay', 'run', { start: 's'.repeat(150) });
  let input = await s.writeInput('replay', { args: [{ count: 0, list: [1, 2, 3] }] });
  await s.readInput('replay', input);
  const first = await s.writeOutput('replay', { count: 1, list: [1, 2, 3] });
  const state = await s.readOutput('replay', first);
  s.source('replay', 'hook:wevt_1', hook);
  input = await s.writeInput('replay', { args: [state, 5] });
  // The step runs in another invocation: its context is rebuilt from the log.
  s.context('step', { recovered: true });
  s.needsRecovery('step', input);
  s.ingest('step', plain({ start: 's'.repeat(150) }), 'run');
  s.ingest('step', first);
  s.ingest('step', plain(hook), 'hook:wevt_1');
  s.needsRecovery('step', input);
  const read = await s.readInput('step', input);
  await s.writeOutput('step', { ...read.args[0], count: 2, note: hook.note });
  s.write();
}

{
  const s = new Scenario('source-refs', 'long strings a hook payload or the run input holds');
  s.context('replay');
  s.source('replay', 'run', { greeting: 'r'.repeat(130), short: 'x'.repeat(10) });
  s.source('replay', 'hook:wevt_2', ['a'.repeat(300), { deep: { s: 'b'.repeat(140) } }]);
  let state = await s.readOutput('replay', await s.writeKept('replay', { log: [] }));
  state = await s.readOutput(
    'replay',
    await s.writeKept('replay', { log: [...state.log, 'a'.repeat(300), 'b'.repeat(140), 'r'.repeat(130), 'a'.repeat(300), 'x'.repeat(10)] }),
  );
  const input = await s.writeInput('replay', { args: [state] });
  const read = await s.readInput('replay', input);
  await s.writeOutput('replay', { ...read.args[0], extra: { quote: 'b'.repeat(140) } });
  s.write();
}

{
  const s = new Scenario('snapshot-bytes', 'changes passing 64 KiB and half the value write it whole');
  s.context('replay');
  const chunk = (i) => String.fromCharCode(97 + (i % 26)).repeat(17_000);
  // Each version is made from the one read back, as a workflow makes it.
  let state = await s.readOutput('replay', await s.writeKept('replay', { base: { text: 'z'.repeat(200_000) }, chunks: [] }));
  for (let i = 0; i < 16; i++) {
    state = await s.readOutput('replay', await s.writeKept('replay', { ...state, chunks: [...state.chunks, chunk(i)] }));
  }
  s.write();
}

{
  const s = new Scenario('snapshot-records', 'a thousand changes write the value whole');
  s.context('replay');
  let state = { keep: { a: 1 } };
  for (let i = 0; i <= 1_002; i++) state = await s.readOutput('replay', await s.writeKept('replay', { n: i, keep: state.keep }));
  s.write({ compact: true });
}

{
  const s = new Scenario('closest-input', 'a value sharing no objects with a known one builds on the closest recent input');
  s.context('replay');
  const a = await s.readOutput('replay', await s.writeKept('replay', { a: 1, b: 'two' }));
  const b = await s.readOutput('replay', await s.writeKept('replay', { c: 3 }));
  const input = await s.writeInput('replay', { args: [a, b] });
  await s.readInput('replay', input);
  await s.writeOutput('replay', { a: 2, b: 'two' });
  s.write();
}

{
  const s = new Scenario('marker', 'the step input marker');
  s.context('replay');
  // A step input of plain values gets the marker and nothing else.
  let input = await s.writeInput('replay', { args: [1, 'two'], closureVars: {} }, { tracked: false });
  await s.readInput('replay', input);
  await s.writeOutput('replay', { a: 1 }, { tracked: false });
  // Values the workflow doesn't freeze are written as they are.
  input = await s.writeInput('replay', { args: [{ list: [1] }] }, { tracked: false });
  await s.readInput('replay', input);
  await s.writeOutput('replay', { list: [1, 2] });
  // A payload that isn't a step invocation isn't marked.
  await s.writeInput('replay', { args: [{ a: 1 }], other: true }, { tracked: false });
  // A step whose input lacks the marker writes no records.
  s.context('old');
  await s.readInput('old', plain({ args: [{ a: 1 }] }));
  await s.writeOutput('old', { a: 2 });
  s.write();
}

{
  const s = new Scenario('shapes', 'values of every kind inside state');
  await inlineRun(
    s,
    [
      () => ({
        nested: [[1, 2], [3]],
        holes: [1, , 3],
        sparse: Object.assign(new Array(40), { 3: 'x' }),
        nums: [0, -0, NaN, Infinity, 1.5e300, 2 ** 53],
        big: 12345678901234567890n,
        bytes: new Uint8Array([1, 2, 3]),
        when: new Date(86_400_000),
        set: new Set(['a', { b: 1 }]),
        dict: Object.assign(Object.create(null), { k: 'v' }),
        text: 'quote " and <tag> \u2028 é',
        und: undefined,
        2: 'index key',
      }),
      (st) => ({ ...st, nested: [...st.nested, [4]], holes: [...st.holes, 5] }),
      (st) => {
        const { und: _, ...rest } = st;
        return { ...rest, nums: [1], 1: 'another' };
      },
      (st) => ({ text: st.text, ...st }),
    ],
    undefined,
  );
  s.write();
}

{
  const s = new Scenario('missing', 'records the context lacks');
  s.context('replay');
  const out = await s.writeKept('replay', { a: { b: 1 }, c: { d: 1 } });
  const first = await s.readOutput('replay', out);
  const patched = await s.writeKept('replay', { ...first, a: { b: 2 } });
  s.context('fresh');
  await s.readFails('fresh', out.replace('"full"', '"ref"'), false);
  await s.readFails('fresh', patched, false);
  await s.readFails('fresh', out.replace('"full"', '"other"'), false);
  s.write();
}

{
  const s = new Scenario('identity-shared', 'one object held twice, and equal objects held apart');
  s.context('replay');
  const item = { id: 1, text: line(1) };
  const state = await s.readOutput(
    'replay',
    await s.writeKept('replay', { first: item, again: item, equal: { id: 1, text: line(1) }, list: [item, { id: 1, text: line(1) }] }),
  );
  // A change of the object held twice changes it in both places.
  const changed = { ...state.first, text: line(3) };
  await s.readOutput('replay', await s.writeKept('replay', { ...state, first: changed, again: changed }));
  // Equal objects written apart in a step's input.
  await s.writeInput('replay', { args: [state.equal, state.first, state.list] });
  s.write();
}

{
  const s = new Scenario('identity-passed-on', 'a frozen value passed on, and an equal value frozen again');
  s.context('replay');
  const state = await s.readOutput('replay', await s.writeKept('replay', { items: [{ id: 1, text: line(1) }], owner: 'ada' }));
  // The value read, passed on: a reference.
  await s.writeInput('replay', { args: [state] });
  // An equal value in new objects, frozen again: no known version holds
  // its objects, so it starts a log of its own.
  await s.writeInput('replay', { args: [structuredClone(state)] });
  // A known version's part passed on inside a value the workflow didn't
  // freeze.
  await s.writeInput('replay', { args: [{ note: 'x', part: state.items[0] }] }, { tracked: false });
  // A step whose input is the value read compares a value frozen again
  // with its input.
  const input = await s.writeInput('replay', { args: [state] });
  const read = await s.readInput('replay', input);
  await s.writeOutput('replay', structuredClone(read.args[0]));
  s.write();
}

{
  const s = new Scenario('identity-derived', 'values made from parts of known ones');
  await inlineRun(
    s,
    [
      () => ({ items: [{ id: 1, text: line(1) }], meta: { owner: 'ada', tags: ['a'] } }),
      // Unchanged parts kept: a patch on the version they belong to.
      (st) => ({ ...st, items: [...st.items, { id: 2, text: line(2) }] }),
      // Parts of two versions: built on the one most parts belong to.
      (st) => ({ items: st.items, meta: { ...st.meta, owner: 'grace' } }),
      // Every part copied: compared with the step's input by value.
      (st) => structuredClone({ ...st, extra: 1 }),
    ],
    undefined,
  );
  s.context('other');
  const a = await s.readOutput('other', await s.writeKept('other', { list: [{ n: 1 }, { n: 2 }] }));
  const b = await s.readOutput('other', await s.writeKept('other', { list: [{ n: 3 }] }));
  // A value holding parts of both: the newest wins a tie.
  await s.writeKept('other', { x: a.list[0], y: b.list[0] });
  // A value holding a known version whole: a reference inside a new log.
  await s.writeKept('other', { whole: a, n: 1 });
  s.write();
}

{
  const s = new Scenario('identity-share-previous', 'a whole copy read on the previous version of its log');
  s.context('replay');
  s.context('reader');
  const outputs = [await s.writeKept('replay', { big: 'a'.repeat(70_000), log: [{ x: 1 }, { x: 2 }] })];
  const first = await s.readOutput('replay', outputs[0]);
  // The changes pass 64 KiB and half the value: written whole on the log.
  outputs.push(await s.writeKept('replay', { ...first, big: 'b'.repeat(70_000) }));
  const second = await s.readOutput('replay', outputs[1]);
  // A part of a whole copy the payload also holds outside it stays as read.
  const third = deepFreeze({ ...second, big: 'c'.repeat(70_000), log: [...second.log] });
  outputs.push(await s.writeKept('replay', { state: third, first: third.log[0] }, { tracked: false }));
  for (const output of outputs) await s.readOutput('reader', output);
  // The same data in new objects whose parts are known: a reference.
  const input = await s.writeInput('replay', { args: [third] });
  // Rebuilt from the log for a step whose input refers to the last.
  s.context('step', { recovered: true });
  for (const output of outputs) s.ingest('step', output);
  await s.readInput('step', input);
  s.write();
}
