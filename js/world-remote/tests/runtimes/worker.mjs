// Runs the smoke test in workerd. Answers its result.
import { smoke } from "./smoke.mjs";

export default {
  async fetch() {
    try {
      return new Response(await smoke());
    } catch (error) {
      return new Response(String(error?.stack ?? error), { status: 500 });
    }
  },
};
