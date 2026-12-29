# `@eriicafes/workflow-world-remote`

A [Workflow SDK](https://workflow-sdk.dev) World that calls a World another
process serves over the World Remote protocol. The SDK's runtime, CLI and web UI use
the server's World as their own.

```sh
npm install @eriicafes/workflow-world-remote
```

Select it with:

```sh
export WORKFLOW_TARGET_WORLD=@eriicafes/workflow-world-remote
export WORKFLOW_REMOTE_URL=https://app.example.com/v1/workflow
export WORKFLOW_REMOTE_TOKEN=...
```

`WORKFLOW_REMOTE_URL` is the server's base URL, which ends with the path the
server mounts World Remote under. `WORKFLOW_REMOTE_TOKEN`, when set, is sent as a bearer token with
every request to the server and is required on the deliveries the server
sends to the app. Both can be passed to `createWorld` instead:

```js
import { createWorld } from "@eriicafes/workflow-world-remote";

const world = await createWorld({
  url: "https://app.example.com/v1/workflow",
  token: process.env.WORKFLOW_REMOTE_TOKEN,
});
```

`createWorld` makes the handshake, and the World has the optional members,
such as `analytics`, `runs.getMany`, `runs.cancelMany` and
`events.subscribe`, only for the features the server serves. Without the batches the Workflow SDK reads and cancels runs one at
a time, and without the event feed it polls a run's log.

## Deliveries

The server's World pushes a run's deliveries to the app's flow route,
`/.well-known/workflow/v1/flow`, which the Workflow SDK serves with the
World's `createQueueHandler`. The handler refuses a delivery without the
token with 401, and every delivery when the World has no token, and answers 500 when the workflow handler throws, which the
server retries. `authorizeDelivery` decides which deliveries are served in
place of the token, such as by a signature or the caller's address:

```js
const world = await createWorld({
  authorizeDelivery: (request) => verifySignature(request),
});
```

An app that is deployed in versions names its deployment, such as its image
tag or commit, with `WORKFLOW_REMOTE_DEPLOYMENT_ID` or `deploymentId`:

```js
const world = await createWorld({ deploymentId: process.env.GIT_SHA });
```

Runs record the deployment that started them. A server that declares
`deploymentAffinity` sends each run's deliveries to its deployment's flow
route, so a run keeps running on the code that started it. Without a
`deploymentId`, the World reports the server's deployment.

## Run IDs

The Workflow SDK makes run IDs synchronously, so the World can't ask the
server for one: a run started with a `region` gets an ID without it.

## Stream writes

A stream write that gets no answer or a 5xx may or may not be stored. When the
server can store a repeated write once, the World sends it again, up to 4
times in 15 seconds. Otherwise, or when that doesn't settle it, the write
fails with an error named `StreamWriteOutcomeUnknownError`, as does every
later write of that writer.

## Servers

What a server serves, the RPC, stream reads, the stream socket, deliveries
and webhooks, is in
[`spec/world-remote.md`](https://github.com/eriicafes/workflow-sdk-native/blob/main/spec/world-remote.md),
with conformance vectors in `spec/vectors/world-remote/`.
