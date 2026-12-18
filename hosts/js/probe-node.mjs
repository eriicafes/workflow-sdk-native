// The probe in Node or Bun: node probe-node.mjs [path to the wasm module]
import { readFileSync, readdirSync } from "node:fs";
import { gzipSync, brotliCompressSync } from "node:zlib";
import { probe } from "./probe.mjs";

const wasmPath = process.argv[2] ?? new URL("../../target/wasm32-unknown-unknown/release/workflow_native_wasm.wasm", import.meta.url);
const vectorDir = new URL("../../spec/vectors/delivery/", import.meta.url);
const vectors = readdirSync(vectorDir).sort().map((name) => JSON.parse(readFileSync(new URL(name, vectorDir))));
const bench = JSON.parse(readFileSync(new URL("../../spec/vectors/bench/orchestrator-replay.json", import.meta.url)));

const bytes = readFileSync(wasmPath);
const runtime = typeof Bun !== "undefined" ? `bun ${Bun.version}` : `node ${process.version}`;
let t = performance.now();
const module = await WebAssembly.compile(bytes);
const compileMs = performance.now() - t;
const result = await probe(module, vectors, { clock: () => performance.now(), bench });
console.log(
  JSON.stringify(
    { runtime, bytes: bytes.length, gzipBytes: gzipSync(bytes, { level: 9 }).length, brotliBytes: brotliCompressSync(bytes).length, compileMs, ...result },
    (_, v) => (typeof v === "number" && !Number.isInteger(v) ? Math.round(v * 100) / 100 : v),
    2,
  ),
);
