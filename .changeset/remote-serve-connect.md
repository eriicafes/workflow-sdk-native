---
"workflow-sdk-native": minor
---

Serve a World with `worlds::remote::serve` and `rpc::Server`, and use one with `RemoteWorld::connect(rpc::Client::new(url), config)`, in place of `server::handler`, `server::routes`, `handlers::RpcHandler` and each World's `http`, `rpc` and `stream_read`.
