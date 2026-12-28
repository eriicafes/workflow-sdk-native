#!/bin/sh
# Builds the core's wasm module twice: for size where the Go module embeds it
# (go/core/wasm/core.wasm), and for speed where the JavaScript package holds
# it (js/native/core.wasm, with its digest in js/native/digest.mjs). Git ignores all three;
# releases add them. wazero compiles the whole module when it loads, so a
# smaller one starts sooner; JavaScript engines compile what they call, so
# there the smaller build only runs slower.
set -eu
cd "$(dirname "$0")/.."
target="${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown"
cargo build -p workflow-sdk-rs-wasm --target wasm32-unknown-unknown --profile release-small
cp "$target/release-small/workflow_sdk_rs_wasm.wasm" go/core/wasm/core.wasm
cargo build -p workflow-sdk-rs-wasm --target wasm32-unknown-unknown --release
module="$target/release/workflow_sdk_rs_wasm.wasm"
cp "$module" js/native/core.wasm
digest=$( (sha256sum "$module" 2>/dev/null || shasum -a 256 "$module") | cut -d ' ' -f 1)
echo "export const CORE_DIGEST = \"$digest\";" > js/native/digest.mjs
