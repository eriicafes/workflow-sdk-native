// Writes the version of the root package.json, which changesets bumps, to the
// crates and the npm packages. With --check it writes nothing and fails
// when one has another version.
import { readFileSync, writeFileSync } from "node:fs";

const root = new URL("../", import.meta.url);
const { version } = JSON.parse(read("package.json"));
const check = process.argv.includes("--check");
const stale = [];

update("Cargo.toml", [
  /(?<=^\[workspace\.package\]\nversion = ")[^"]+/gm,
  /(?<=^workflow-sdk-rs[a-z-]* = \{ path = .*version = ")[^"]+/gm,
]);
// The workspace's crates, which have no source.
update("Cargo.lock", [
  /(?<=^name = "workflow-sdk-rs[a-z-]*"\nversion = ")[^"]+(?="\n(?!source))/gm,
]);
for (const name of ["native", "world-remote"]) {
  update(`js/${name}/package.json`, [/(?<=^  "version": ")[^"]+/gm]);
}

if (check && stale.length > 0) {
  console.error(`not at version ${version}: ${stale.join(", ")}`);
  process.exit(1);
}

function update(path, patterns) {
  const text = read(path);
  let updated = text;
  for (const pattern of patterns) {
    if (updated.search(pattern) === -1) {
      throw new Error(`${path} has no version matching ${pattern}`);
    }
    updated = updated.replace(pattern, version);
  }
  if (updated === text) return;
  stale.push(path);
  if (!check) writeFileSync(new URL(path, root), updated);
}

function read(path) {
  return readFileSync(new URL(path, root), "utf8");
}
