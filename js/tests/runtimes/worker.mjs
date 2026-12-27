// Plays the delivery vectors through the package in workerd, which loads
// the module with the package's `workerd` loader. Answers how many played
// and the codec a round trip of a compressed payload compressed with.
import { Instance } from "@eriicafes/workflow-native";
import { loadModule } from "@eriicafes/workflow-native/module";
import { precompiledModule } from "@eriicafes/workflow-native/precompiled";
import vectors from "./vectors.json";
import { play, roundTrip } from "../play.mjs";

export default {
  async fetch() {
    try {
      if (precompiledModule !== (await loadModule())) throw new Error("the precompiled module is not the packaged one");
      const instance = await Instance.create(await loadModule());
      for (const vector of vectors) play(instance, vector);
      return new Response(`played ${vectors.length}, ${roundTrip(instance, vectors)}`);
    } catch (error) {
      return new Response(String(error?.stack ?? error), { status: 500 });
    }
  },
};
