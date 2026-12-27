#!/bin/sh
# Builds the core's wasm module and places it where the Go module embeds it
# (go/core/wasm/core.wasm) and where the JavaScript package holds it
# (js/core.wasm, with its digest in js/digest.mjs). Git ignores all three;
# releases add them.
set -eu
cd "$(dirname "$0")/.."
cargo build -p workflow-sdk-rs-wasm --target wasm32-unknown-unknown --release
module="${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/release/workflow_sdk_rs_wasm.wasm"
cp "$module" go/core/wasm/core.wasm
cp "$module" js/core.wasm
digest=$( (sha256sum "$module" 2>/dev/null || shasum -a 256 "$module") | cut -d ' ' -f 1)
echo "export const CORE_DIGEST = \"$digest\";" > js/digest.mjs
