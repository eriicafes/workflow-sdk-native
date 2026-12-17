# Conformance

Every core build and every binding runs the same test vectors, so languages
cannot drift apart. The vectors live in `spec/vectors/`. go-workflow's
`workflowtest` cases and its `sdk_*` ports of the Workflow SDK's tests are
their first source.

## Kinds of vectors

- **Wire vectors** (`vectors/wire/`): a message in JSON and its CBOR bytes in
  hex. Every binding decodes both and re-encodes them byte for byte. They pin
  the encoding of each type in `crates/protocol`.
- **Seed vectors** (`vectors/seed/`): a run ID, workflow name and deployment
  ID, followed by a sequence of draws (correlation IDs, hook tokens, random
  bytes) and what each returns. They pin the run's seed.
- **Payload vectors** (`vectors/payload/`): devalue text, envelope options and
  the resulting payload bytes; keys are test keys. They pin the envelope.
- **Delivery vectors** (`vectors/delivery/`): a scripted delivery. The
  vector lists:
  - the starting log and delivery;
  - the exact `Next` sequence the core must produce;
  - the `HostInput` and `Command` answers to feed it, interleaved.

  They pin execution, and run against the core alone, with no World, SDK or
  language code.

## Format

Each vector is one JSON file:

```json
{
  "name": "step completes on its first attempt",
  "source": "go-workflow worlds/core/durable_step_test.go > TestDurableStepRecordsRetryAndCompletionEvents",
  "kind": "delivery",
  "start": { "...": "DeliveryStart" },
  "script": [
    { "expect": { "type": "effects", "effects": ["..."] } },
    { "send": { "now": 0, "input": { "type": "effectCompleted", "...": "..." } } },
    { "expect": { "type": "activate", "...": "..." } },
    { "command": { "type": "scheduleStep", "...": "..." }, "reply": { "type": "stepScheduled", "...": "..." } },
    { "send": { "now": 0, "input": { "type": "yield", "result": { "type": "blocked" } } } },
    { "expect": { "type": "done", "outcome": { "type": "ack" } } }
  ]
}
```

`source` names the upstream test the vector came from, as go-workflow's
`// SDK:` comments do, so every upstream test is accounted for.

### Seed vectors

A seed vector names a run and lists the draws its seed makes, in order. Each
draw is an object with one key, the kind of draw, whose value is what the
draw returns:

```json
{
  "name": "all draw kinds, with a Workflow SDK workflow name",
  "source": "go-workflow worlds/core/testdata/seed.json, generated with seedrandom, ulid's monotonicFactory and Nano ID",
  "kind": "seed",
  "runId": "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX",
  "workflowName": "workflow//./src/workflows/order//processOrder",
  "deploymentId": "dpl_abc123",
  "createdAt": 1742984105076,
  "draws": [
    {"float": 0.8226783384368473},
    {"ulid": "01JQ8Z5K3MFYCPCM3H3DPQJ2AE"},
    {"hookToken": "NRn7NjuHE-11NYsT2ijIG"},
    {"bytes": "5ec7a3f8a7"}
  ]
}
```

- `createdAt` is the time read from the run ID, in Unix milliseconds, with
  the regional tag bit cleared.
- `float` is a value in [0, 1).
- `ulid` is a correlation ULID, without its `step_`, `hook_` or `wait_`
  prefix.
- `hookToken` is a hook token.
- `bytes` is random bytes in hex; its length says how many to draw.

## Running them

- **The Rust core**: a test in `crates/core` runs every vector.
- **Bindings**: each runs the wire, seed and payload vectors against its own
  code, and the delivery vectors through its C ABI or wasm build.
