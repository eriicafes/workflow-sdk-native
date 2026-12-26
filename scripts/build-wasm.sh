#!/bin/sh
# Builds the core's wasm module and places it where the Go module embeds it
# (go/core/wasm/core.wasm) and where the JavaScript package holds it
# (js/core.wasm). Git ignores both; releases add them.
set -eu
cd "$(dirname "$0")/.."
cargo build -p workflow-native-wasm --target wasm32-unknown-unknown --release
module="${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/release/workflow_native_wasm.wasm"
cp "$module" go/core/wasm/core.wasm
cp "$module" js/core.wasm
