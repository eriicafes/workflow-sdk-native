// Plays the delivery vectors through the package in Bun, which loads the
// module with the package's `bun` loader. Prints how many played.
import { readdirSync, readFileSync } from "node:fs";
import { Instance } from "@workflow/native";
import { play } from "../play.mjs";

const dir = new URL("../../../spec/vectors/delivery/", import.meta.url);
const vectors = readdirSync(dir).map((name) => JSON.parse(readFileSync(new URL(name, dir), "utf8")));
const instance = await Instance.create();
for (const vector of vectors) play(instance, vector);
console.log(`played ${vectors.length}`);
