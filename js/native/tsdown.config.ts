import { defineConfig } from "tsdown";

export default defineConfig({
  clean: true,
  // The loaders in module/ and the digest are published beside dist/ as they
  // are, and picked by the package's own import conditions.
  deps: { neverBundle: [/^#/] },
  dts: true,
  entry: ["src/{index,world,module,precompiled,digest}.ts", "src/vercel/{go,rust}/index.ts", "src/vercel/rust/cargo.ts"],
  format: ["esm"],
  outDir: "dist",
  unbundle: true,
});
