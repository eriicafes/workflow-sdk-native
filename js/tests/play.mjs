// Plays a delivery vector of spec/vectors/delivery through an instance of
// the package's module: each step's request has the expected type, and the
// delivery ends with the expected outcome. Throws on the first mismatch.
// It uses nothing but the package, so every runtime's test runs it.
import { decode, encode } from "@workflow/native";

export function play(instance, vector) {
  const [session, first] = instance.start(encode(vector.start));
  let next = decode(first);
  try {
    for (const [index, step] of vector.script.entries()) {
      const at = `${vector.name}: step ${index}`;
      if (step.expect) {
        expect(next.type, step.expect.type, at);
        if (next.type === "done" && !equal(next.outcome, step.expect.outcome)) {
          throw new Error(`${at}: outcome ${JSON.stringify(next.outcome)}, want ${JSON.stringify(step.expect.outcome)}`);
        }
      } else if (step.send) {
        next = decode(session.send(encode(step.send)));
      } else if (step.stepCommand) {
        expect(decode(session.stepCommand(encode(step.stepCommand))).type, step.reply.type, at);
      } else {
        expect(decode(session.command(encode(step.command))).type, step.reply.type, at);
      }
    }
  } finally {
    session.free();
  }
}

function expect(got, want, at) {
  if (got !== want) throw new Error(`${at}: got ${got}, want ${want}`);
}

function equal(a, b) {
  if (a === b) return true;
  if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) return false;
  if (Array.isArray(a) !== Array.isArray(b)) return false;
  const keys = Object.keys(a);
  return keys.length === Object.keys(b).length && keys.every((key) => equal(a[key], b[key]));
}
