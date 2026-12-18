#!/bin/sh
# Builds the core's wasm module and places it where the Go module embeds it,
# go/core/wasm/core.wasm. Git ignores it there; release tags of the Go
# module commit it.
set -eu
cd "$(dirname "$0")/.."
cargo build -p workflow-native-wasm --target wasm32-unknown-unknown --release
cp target/wasm32-unknown-unknown/release/workflow_native_wasm.wasm go/core/wasm/core.wasm
