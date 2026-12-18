# @workflow/native

The Workflow SDK native core as a WebAssembly module, for JavaScript
runtimes: the module, a loader for Node, Bun, Deno, workerd, edge runtimes
and browsers, the worker protocol's CBOR codec, and its TypeScript types.

```js
import { decode, encode, Instance } from "@workflow/native";

const instance = await Instance.create();
const [session, first] = instance.start(encode(deliveryStart));
let next = decode(first);
// Answer each Next as spec/worker-protocol.md describes, then:
session.free();
```

An instance runs one delivery at a time. The protocol is described in
[spec/worker-protocol.md](https://github.com/eriicafes/workflow-sdk-native/blob/main/spec/worker-protocol.md).

`@workflow/native/world` answers the core's World calls with a Workflow SDK
World. `capabilitiesOf(world)` and `environmentOf(world)` give the
`capabilities` and `environment` of the `DeliveryStart`, so a run's first
message from a client in another environment is refused. When the delivery
ends with a `Done` that carries a `refusal`, log it as an error, as the SDK's
runtime logs a refused delivery: the message is acknowledged without
running.
