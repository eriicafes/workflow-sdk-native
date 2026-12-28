// Plays the delivery vectors through the package in Bun, which loads the
// module with the package's `bun` loader. Prints how many played and the
// codec a round trip of a compressed payload compressed with.
import { readdirSync, readFileSync } from "node:fs";
import { Instance } from "@eriicafes/workflow-native";
import { loadModule } from "@eriicafes/workflow-native/module";
import { play, roundTrip } from "../play.mjs";

const dir = new URL("../../../../spec/vectors/delivery/", import.meta.url);
const vectors = readdirSync(dir).map((name) => JSON.parse(readFileSync(new URL(name, dir), "utf8")));
const instance = await Instance.create(await loadModule());
for (const vector of vectors) play(instance, vector);
console.log(`played ${vectors.length}, ${roundTrip(instance, vectors)}`);
