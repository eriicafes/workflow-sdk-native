// Plays the delivery vectors through the package in workerd, which loads
// the module with the package's `workerd` loader. Answers how many played.
import { Instance } from "@workflow/native";
import vectors from "./vectors.json";
import { play } from "../play.mjs";

export default {
  async fetch() {
    try {
      const instance = await Instance.create();
      for (const vector of vectors) play(instance, vector);
      return new Response(`played ${vectors.length}`);
    } catch (error) {
      return new Response(String(error?.stack ?? error), { status: 500 });
    }
  },
};
