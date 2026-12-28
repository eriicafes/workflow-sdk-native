# workflow-sdk-native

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
