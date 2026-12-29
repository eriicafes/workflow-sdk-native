#!/usr/bin/env bash
# Runs the Workflow SDK's World conformance suites, with this repository's
# js/world-remote as the client, on a World the Rust SDK serves.
#
# SDK_DIR is a checkout of github.com/vercel/workflow, at SDK_COMMIT in
# .github/workflows/main.yml, which needs no install. Arguments are passed to
# vitest, such as -t to select tests.
set -euo pipefail

: "${SDK_DIR:?SDK_DIR must be a checkout of github.com/vercel/workflow}"
SDK_DIR="$(cd "$SDK_DIR" && pwd)"
export SDK_DIR
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PORT="${PORT:-4100}"
export WORKFLOW_REMOTE_TOKEN="${WORKFLOW_REMOTE_TOKEN:-conformance}"
export WORLD_REMOTE_SERVER="http://127.0.0.1:$PORT/v1/workflow"

cd "$ROOT"
cargo build -p workflow-sdk-rs --example remote_server --features server,remote,local
SERVER_ADDR="127.0.0.1:$PORT" "${CARGO_TARGET_DIR:-target}/debug/examples/remote_server" &
server=$!
trap 'kill "$server" 2>/dev/null || true' EXIT
curl -s -o /dev/null --retry 30 --retry-connrefused --retry-delay 1 "$WORLD_REMOTE_SERVER"

pnpm --dir js/world-remote test:conformance "$@"
