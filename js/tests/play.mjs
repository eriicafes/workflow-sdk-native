// Plays a delivery vector of spec/vectors/delivery through an instance of
// the package's module: each turn holds the expected actions, and the
// delivery ends with the expected outcome. Throws on the first mismatch.
// It uses nothing but the package, so every runtime's test runs it.
import { decode, encode, Host } from "@eriicafes/workflow-native";

export function play(instance, vector) {
  for (const _ of playSteps(instance, vector));
}

// Plays a vector as play does, yielding after each step.
export function* playSteps(instance, vector) {
  const [session, first] = instance.start(new Host(vector.host), encode(vector.start));
  let turn = decode(first);
  try {
    for (const [index, step] of vector.script.entries()) {
      const at = `${vector.name}: step ${index}`;
      if (step.turn) {
        if (step.feed) turn = decode(session.feed(encode(step.feed)));
        expect(turn.actions.map((action) => action.type).join(), step.turn.actions.map((action) => action.type).join(), at);
        const done = turn.actions.find((action) => action.type === "done");
        const want = step.turn.actions.find((action) => action.type === "done");
        if (done && !equal(done.outcome, want.outcome)) {
          throw new Error(`${at}: outcome ${JSON.stringify(done.outcome)}, want ${JSON.stringify(want.outcome)}`);
        }
      } else if (step.stepCommand) {
        expect(decode(session.stepCommand(encode(step.stepCommand))).type, step.reply.type, at);
      } else {
        expect(decode(session.command(encode(step.command))).type, step.reply.type, at);
      }
      yield;
    }
  } finally {
    session.free();
  }
}

// Plays step-completes (`vector`) with `input` as its step input, up to the
// step_completed write of `output`, and returns the step input the core
// handed out and the result payload it wrote.
export function completeStep(instance, vector, input, output) {
  const start = structuredClone(vector.start);
  start.message.stepInput.input = input;
  const [session, first] = instance.start(new Host(vector.host), encode(start));
  const started = (turn) => turn.actions.find((action) => action.type === "startStep");
  try {
    let turn = decode(first);
    for (const step of vector.script) {
      if (started(turn)) break;
      if (step.feed) turn = decode(session.feed(encode(step.feed)));
    }
    const { stepId, input: stepInput } = started(turn);
    const stepDone = { type: "stepDone", stepId, outcome: { type: "completed", output } };
    turn = decode(session.feed(encode({ now: vector.start.now, answers: [stepDone] })));
    return { stepInput, result: turn.actions[0].call.input.event.data.result };
  } finally {
    session.free();
  }
}

// Completes step-completes' step with a compressible output, then gives the
// payload the core wrote back as a step input, which must open to the
// output. Returns the payload's compression prefix.
export function roundTrip(instance, vectors) {
  const vector = vectors.find((vector) => vector.name.startsWith("a step completes on its first attempt"));
  const text = JSON.stringify(Array.from({ length: 400 }, (_, i) => `item ${i}`));
  const output = new TextEncoder().encode(`devl${text}`);
  const { result } = completeStep(instance, vector, vector.start.message.stepInput.input, output);
  const { stepInput } = completeStep(instance, vector, result, output);
  if (!equal([...stepInput], [...output])) throw new Error("a compressed payload opens to another text");
  return new TextDecoder().decode(result.subarray(0, 4));
}

function expect(got, want, at) {
  if (got !== want) throw new Error(`${at}: got ${got}, want ${want}`);
}

// Compares a decoded message with a vector's JSON, where times are Unix
// milliseconds.
function equal(a, b) {
  if (a instanceof Date) a = a.getTime();
  if (a === b) return true;
  if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) return false;
  if (Array.isArray(a) !== Array.isArray(b)) return false;
  const keys = Object.keys(a);
  return keys.length === Object.keys(b).length && keys.every((key) => equal(a[key], b[key]));
}
