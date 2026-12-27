#!/usr/bin/env bash
# Runs the Workflow SDK's e2e suite against the Rust SDK's Worlds. By default
# the Workflow SDK's nitro-v3 workbench app runs with world-remote as its
# World, backed by the harness in this package, which delivers to the app
# with a RemoteExecutor. With SDK_APP=rust, the suite runs this package's Rust
# ports of its fixtures instead, which the harness runs in process and
# declares in e2e-conformance.json.
#
#   e2e-suite.sh prepare   installs and builds the app in SDK_DIR
#   e2e-suite.sh run       starts the harness and the app, then runs the suite
#
# SDK_DIR is a checkout of github.com/vercel/workflow, at SDK_COMMIT in
# .github/workflows/main.yml, outside this repository. HARNESS_WORLD selects
# the World, as in the harness, and DATABASE_URL is the postgres World's
# database. SDK_LOCAL=1 uses this repository's crates and its build of
# js/world-remote in place of the published packages. Arguments after the
# command are passed to vitest, such as -t to select tests.
set -euo pipefail

: "${SDK_DIR:?SDK_DIR must be a checkout of github.com/vercel/workflow}"
SDK_DIR="$(cd "$SDK_DIR" && pwd)"
E2E_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(dirname "$E2E_DIR")"
case "$SDK_DIR/" in
"$ROOT"/*)
	echo "SDK_DIR must be outside $ROOT" >&2
	exit 2
	;;
esac
SDK_APP="${SDK_APP:-nitro}"
SDK_LOCAL="${SDK_LOCAL:-}"
NITRO_DIR="$SDK_DIR/workbench/nitro-v3"
# The suite runs the workflow CLI from the app's directory, so the Rust app's
# directory holds its conformance declaration beside the nitro app's
# node_modules.
RUST_APP_DIR="$SDK_DIR/workbench/rust"
APP_PORT="${APP_PORT:-3000}"
HARNESS_PORT="${HARNESS_PORT:-4100}"

export WORKFLOW_REMOTE_TOKEN="${WORKFLOW_REMOTE_TOKEN:-sdk-e2e}"
export WORKFLOW_REMOTE_URL="http://127.0.0.1:$HARNESS_PORT/v1/workflow"
# The app and the suite load world-remote by path, as the checkout's
# node_modules does not have it.
if [ -n "$SDK_LOCAL" ]; then
	WORLD_REMOTE="$ROOT/js/world-remote"
else
	WORLD_REMOTE="$E2E_DIR/node_modules/@eriicafes/workflow-world-remote"
fi
export WORKFLOW_TARGET_WORLD="$WORLD_REMOTE/dist/index.mjs"
# The app serves its manifest, which the suite reads, when built with this.
export WORKFLOW_PUBLIC_MANIFEST=1

prepare() {
	if [ -n "$SDK_LOCAL" ]; then
		(cd "$ROOT/js" && pnpm install --frozen-lockfile --filter ./world-remote && pnpm --filter ./world-remote build)
	else
		(cd "$E2E_DIR" && npm install --no-package-lock --no-audit --no-fund)
	fi
	cd "$SDK_DIR"
	pnpm install --frozen-lockfile --filter "@workflow/example-nitro..." --filter "@workflow/core..." --filter .
	pnpm turbo run build --filter "@workflow/example-nitro^..."
	# The workbench apps link their workflows from workbench/example.
	CI=true ./scripts/resolve-symlinks.sh workbench/nitro-v3
	mkdir -p "$RUST_APP_DIR"
	ln -sfn "$NITRO_DIR/node_modules" "$RUST_APP_DIR/node_modules"
	if [ "$SDK_APP" != rust ]; then
		(cd "$NITRO_DIR" && pnpm build)
	fi
}

build_harness() {
	local patches=()
	if [ -n "$SDK_LOCAL" ]; then
		patches=(
			--config "patch.crates-io.workflow-sdk-rs.path='$ROOT/crates/sdk'"
			--config "patch.crates-io.workflow-sdk-rs-core.path='$ROOT/crates/core'"
			--config "patch.crates-io.workflow-sdk-rs-macros.path='$ROOT/crates/sdk-macros'"
			--config "patch.crates-io.workflow-sdk-rs-protocol.path='$ROOT/crates/protocol'"
		)
	fi
	(cd "$E2E_DIR" && cargo build ${patches[@]+"${patches[@]}"})
}

run() {
	# Globals, since the trap runs after run returns.
	pids=()
	trap 'kill "${pids[@]:-}" 2>/dev/null || true; wait 2>/dev/null || true' EXIT

	build_harness
	harness="${CARGO_TARGET_DIR:-$E2E_DIR/target}/debug/workflow-e2e"

	if [ "$SDK_APP" = rust ]; then
		cp "$E2E_DIR/e2e-conformance.json" "$RUST_APP_DIR/"
		HARNESS_ADDR="127.0.0.1:$HARNESS_PORT" HARNESS_APP=rust "$harness" </dev/null &
		pids+=($!)
		app_url="http://127.0.0.1:$HARNESS_PORT"
		app_dir="$RUST_APP_DIR"
	else
		HARNESS_ADDR="127.0.0.1:$HARNESS_PORT" \
			HARNESS_REMOTE_URL="http://localhost:$APP_PORT/.well-known/workflow/v1/flow" \
			"$harness" </dev/null &
		pids+=($!)
		(cd "$NITRO_DIR" && PORT="$APP_PORT" exec node .output/server/index.mjs) &
		pids+=($!)
		app_url="http://localhost:$APP_PORT"
		app_dir="$NITRO_DIR"
	fi

	curl -sf -o /dev/null --retry 30 --retry-connrefused --retry-delay 1 \
		"$app_url/.well-known/workflow/v1/manifest.json"

	cd "$SDK_DIR"
	# The suite mints a GitHub Actions OIDC token for the trusted-source
	# headers of an app deployed on Vercel. The app here is local, and the
	# minting's retries can outlast the suite's manifest request.
	env -u ACTIONS_ID_TOKEN_REQUEST_URL -u ACTIONS_ID_TOKEN_REQUEST_TOKEN \
		APP_NAME="$(basename "$app_dir")" WORKBENCH_APP_PATH="$app_dir" DEPLOYMENT_URL="$app_url" \
		pnpm vitest run packages/core/e2e/e2e.test.ts "$@"
}

command="${1:-}"
shift || true
case "$command" in
prepare) prepare ;;
run) run "$@" ;;
*)
	echo "usage: e2e-suite.sh prepare|run [vitest arguments]" >&2
	exit 2
	;;
esac
