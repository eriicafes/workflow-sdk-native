# workflow-sdk-native

## 0.6.0

### Minor Changes

- 1b13bb2: Removed `ClientCall::is_analytics`.
- 34f0fa4: Removed `StoreConfig.conditions`, `StoreCommit.conditions` and `StoreCondition`: a delivery reads a run again before each write, so attributes set while it runs are kept.
- 4909e6d: Renamed the protocol's `RulesRead` to `Lookup`, `RulesRecord` to `Match`, `RulesWrite` to `Write` and `StoreCommit` to `Changes`, whose `expire` and `reclaim` are now `expiry` and `releasePending`.
- 6ec204c: Renamed the protocol's `StoreConfig` to `TransactionsOptions`, `RulesLimits` to `TransactionsLimits`, `StoreRequest` to `TransactionRequest` and `StoreAnswer` to `TransactionAnswer`, along with the message fields that hold them: reads carry `lookups`, answers carry `matches` and commits carry `changes`.
- 3981e20: The Rust Postgres World runs on tokio-postgres instead of SQLx: `Config::pool` is a `deadpool_postgres::Pool` and needs a `direct_connection_string`.
- 424c22a: Replaced the Rust `Store` trait with `Transactions` and `World::store` with `World::transactions`: a World answers its clients' writes with `worlds::worldkit` instead of `worlds::store::call`.

### Patch Changes

- bb21da4: A World may answer a read with a conflict, so a deadlock while the Rust Postgres World reads no longer fails the write.
- 992808e: The Local World uses less CPU when many runs are active.
- cdce954: Rust deliveries write through the Store of the Local and Postgres Worlds, and run steps while a write commits.

## 0.5.1

### Patch Changes

- 2f615cc: A run's first delivery no longer reads the run's log again when the World pushes its `run_created`.

## 0.5.0

### Minor Changes

- 21d1bb7: A host can keep a run's frozen state itself with `DeliveryStart.stateRecords`, so passing frozen values between steps no longer costs time in their size.
- 82099f6: The Postgres World's `runs.list` answers 20 runs by default rather than 200, and `hooks.list` and `events.listByCorrelationId` 100 rather than 20.
- 78de05a: The Postgres World lists runs, steps and hooks in ID order and its cursors are the last ID, as world-postgres's are, so cursors from earlier versions don't continue a list.
- 72f8b94: A stream reader of the Rust SDK goes on after a failed read, as often as the Workflow SDK's `WORKFLOW_FRAMED_STREAM_MAX_*` variables allow.

## 0.4.2

### Patch Changes

- 7a5c2e2: Runs in progress may replay differently: a lock slot that arrives after its `lock()` call was dropped counts as held, so the run fails with `LockLostError` once its lease runs out.
- f01c73b: A payload is refused when it holds a sparse array longer than 100,000, as in the Workflow SDK, or expands far beyond its size.
- f01c73b: The Postgres World recovers at once from lost connections and cancelled calls, and its retention sweep keeps to its own app's runs.

## 0.4.1

### Patch Changes

- 65132fc: A run no longer fails with a replay divergence when a child it awaits ends while it reads its children's statuses.
- 3b14152: The Local World's event feed ends at a hook resume, as the Postgres World's does.

## 0.4.0

### Minor Changes

- 0203de5: A `Step` command with `replayOnly` replays a recorded step without its input, and is answered `StepUnrecorded` when the log lacks the step.

## 0.3.0

### Minor Changes

- f8af1c8: Opening a World and serving a flow route refuse a `Registry` that holds no workflows or steps.
- 84d0f7c: `Config::max_events` of the Local and Postgres Worlds is removed; `WORKFLOW_MAX_EVENTS` sets it.
- f8af1c8: `@eriicafes/workflow-world-remote` errors have the Workflow SDK's `code` and `status`, such as 410 for an expired run.
- 17c2109: `@eriicafes/workflow-world-remote` sends a stream write whose answer is lost again only when the server stores it once, and otherwise fails with `StreamWriteOutcomeUnknownError`.
- f3df495: Add the Postgres World's `Config::deployment_affinity`.
- 0f5c1ac: Add `Config::direct_connection_string` to the Postgres World for migrations and `LISTEN`, and read `POSTGRES_URL`, `WORKFLOW_POSTGRES_DIRECT_URL`, `DATABASE_URL_UNPOOLED` and `POSTGRES_URL_NON_POOLING`.
- f8af1c8: Local and Postgres Worlds without an executor post deliveries to the flow route under `base_url`, which replaces Postgres's `deliver_over_http` and `routes`.
- 7761b56: The Postgres World opens at most 10 connections by default rather than 20, and reads `GRAPHILE_WORKER_SCHEMA`.
- 0f5c1ac: Add `Config::prepared_statements` to the Postgres World.
- f8af1c8: World Remote sends event data as CBOR, so its server and clients must be upgraded together.
- 0d42025: `remote::serve` refuses every request when `WORKFLOW_REMOTE_TOKEN` is unset, unless `ServeOptions::token` is `None`.
- 17c2109: A remote stream write whose answer is lost is sent again only on a World whose sessions implement the new `StreamWriteDeduper`, and otherwise fails with `StreamWriteOutcomeUnknownError`.
- 17c2109: Remove `world.getManifest`, with Rust's `ServeOptions::manifest` and `handlers::Manifest` and npm's `Manifest`.
- 17c2109: `rpc::Server` serves the stream socket when a request carries hyper's upgrade.
- 0357316: Add `rpc::VERSION`, the version of the RPC protocol.
- f8af1c8: The Local and Postgres Worlds start from a single migration with the Workflow SDK's tables, and refuse databases of earlier releases.
- 5fa2806: `WORKFLOW_SPEC_VERSION` takes 9 to 11 on every World, `Config::spec_version` is removed, and runs before spec version 9 are refused.
- 8a86395: A stream writer buffers up to 8 MiB and stores at most 1 MiB at once, and reads the Workflow SDK's `WORKFLOW_STREAM_MAX_*` variables.
- 4389f74: A `StreamWriteSession` can write and close after `release`, and must implement `dispose`.
- 54b69c0: The Vercel World's `Config` holds `token`, `vercel_api_url`, `project_config`, `http_client`, `queue_url` and `public_url`, and everything else comes from the environment.
- 706798a: The Vercel World reads `WORKFLOW_REQUEST_TIMEOUT_MS` and `WORKFLOW_VERCEL_QUEUE_TIMEOUT_MS`, and no longer reads `WORKFLOW_EVENTS_TRANSPORT_WS_OVERRIDE_WORKFLOWS`.
- e00181c: Rename `vercel::Options` to `Config` and Postgres's `worker_concurrency` to `queue_concurrency`, take `hook_retention_limit` as a `Duration`, and remove the Vercel World's `usage`.
- f8af1c8: Worlds open with one `Config` that holds the executor and reads its unset fields from the environment, instead of `open_default`, `open_with`, `from_env` and `start`, and `VercelWorld::new` returns a `Result`.
- f8af1c8: Rename `remote::queue` and `vercel::queue` to `flow` and `QueueHandler` to `FlowHandler`, and add `flow` to the Local and Postgres Worlds, `remote::webhook`, and a `handler` of both routes to all three.
- f8af1c8: Rename `World::base_url` to `public_url` and set it with `Config::public_url` or `WORKFLOW_PUBLIC_URL`, which webhook URLs are made under.
- e00181c: Rename World types and functions to the Workflow SDK's names, such as `PaginatedResponse`, `RunsCancelManyInput` and `World::get_encryption_key_for_run`.

### Patch Changes

- b512006: The Rust build step's flow trigger follows `WORKFLOW_QUEUE_NAMESPACE`.

## 0.2.0

### Minor Changes

- 1c7aba7: `World::tag_run_id` is async.
- 1c7aba7: A Remote World without a token refuses deliveries to its flow route unless `authorize` is set.
- 1c7aba7: `@eriicafes/workflow-world-remote` speaks the new World Remote protocol, and refuses deliveries when it has no token or `authorizeDelivery`.
- 1c7aba7: World Remote calls each method at its own path, `POST {base}/rpc/{method}`, and serves streams, stream sockets and the event feed under `/rpc` too.
- 1c7aba7: Serve a World with `worlds::remote::serve` and `rpc::Server`, and use one with `RemoteWorld::connect(rpc::Client::new(url), config)`, in place of `server::handler`, `server::routes`, `handlers::RpcHandler` and each World's `http`, `rpc` and `stream_read`.
- 1c7aba7: Remove `Client`: use `with_world`, `start_on` and the crate root's functions, which take or use a World.
- 5d2e6ae: Remove `oidc_token` from the Vercel World's `Options`.
- 5d2e6ae: Add `use_request`, which gives the Vercel World the OIDC token of a request, as its webhook handler and the RPC server do. The World also reads `VERCEL_OIDC_TOKEN_FILE`.

### Patch Changes

- ebe2b84: `withWorkflow` accepts any Vercel config, and refuses a `framework` with no `buildCommand` or `build` script.

## 0.1.0

### Minor Changes

- 7eb0dd4: First release.
