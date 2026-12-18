// The probe as a workerd worker. workerd advances its clock only across
// I/O, so the probe waits on a timer around each measurement.
import module from "./core.wasm";
import vectors from "./vectors.json";
import bench from "./bench.json";
import { probe } from "./probe.mjs";

export default {
  async fetch() {
    const result = await probe(module, vectors, {
      clock: () => Date.now(),
      settle: () => new Promise((resolve) => setTimeout(resolve, 0)),
      budgetMs: 500,
      bench,
    });
    return Response.json({ runtime: "workerd", ...result });
  },
};
