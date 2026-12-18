# Hosts

Hosts drive the core's machine over its C ABI or wasm module and make the
World calls it asks for (`spec/worker-protocol.md`).

- `go/`: the Go host on wazero, over a go-workflow World. Its tests run step
  deliveries end to end on go-workflow's test World.
- `js/`: a loader of the wasm module for any JavaScript runtime, and a
  probe that measures it in Node, Bun and workerd.

Build the module first:

```sh
cargo build -p workflow-native-wasm --target wasm32-unknown-unknown --release
```

Then:

```sh
(cd go && go test ./... && go test -run XXX -bench .)
(cd js && pnpm install && node probe-node.mjs && bun probe-node.mjs && node probe-workerd.mjs)
```

The native measurements come from `cargo bench -p workflow-native-ffi
--features json`.

## Measurements

Taken on 2026-12-17 on a 4-core 2.3 GHz Xeon, with the release module
(`opt-level` 3, LTO, stripped). The JS probe replays the 15 delivery
vectors (94 calls). The Go benchmarks replay a step delivery against
go-workflow's test World (8 calls).

Module size: 870,895 bytes, 306,116 gzipped and 239,311 with brotli. With
the `json` feature it is 1,260,442 bytes, 308,650 with brotli; the JSON rows
below are from that build. `opt-level` "s" and "z" save 6% and 15% of the
raw size, but make calls 25% and 100% slower.

| | Node 22 | Bun 1.4 | workerd | Go 1.26, wazero 1.12 | Native |
|---|---|---|---|---|---|
| Compile | 2.3 ms (lazy) | 8.9 ms | at load | 355 µs per instance (instantiate only) | |
| Instantiate | 0.2 ms | 1.1 ms | 1 ms | | |
| First delivery | 5.8 ms | 1.8 ms | 7 ms | | |
| Empty call | 1.5 ns | 1.6 ns | 1.5 ns | 14 ns | |
| Call, CBOR, core only | 3.0 µs | 2.3 µs | 2.7 µs | 4.1 µs | 1.5 µs |
| Call, JSON, core only | 3.4 µs | 2.8 µs | 3.5 µs | | |
| Call, CBOR, with the host's codec | 6.9 µs | 6.8 µs | 6.6 µs | | |
| Call, JSON, with the host's codec | 6.2 µs | 4.0 µs | 5.5 µs | | |
| Whole step delivery on the test World | | | | 160 µs | |

What they show:

- Crossing the boundary is free next to the work of a call: a call costs
  decoding its message and encoding the next, which grows with the
  message's size. Batching commands would save crossings that cost
  nanoseconds, so commands stay one per call.
- A call costs single microseconds, against milliseconds for a World call
  over the network, so the core adds little to a delivery.
- In JavaScript, JSON costs about as much as CBOR, and less in Bun.
- cbor-x writes integers past 32 bits, such as millisecond timestamps, as
  floats. The core reads timestamps and durations written that way.

### Long replay

Taken on 2026-12-18 on the same machine. An orchestrator delivery replays
`spec/vectors/bench/orchestrator-replay.json`: a log of 1,001 events in one
page (333 steps), the workflow's 333 commands, and the run's end. Times are
per delivery; "core only" sends bytes already encoded.

| | Node 22 | Bun 1.4 | workerd | Native |
|---|---|---|---|---|
| Delivery, CBOR, core only | 1.36 ms | 1.33 ms | 1.41 ms | 1.42 ms |
| Delivery, JSON, core only | | | | 1.40 ms |
| Delivery, CBOR, with the host's codec | 3.2 ms | 2.7 ms | 3.2 ms | |
| Decoding the page alone, CBOR (236 KB) | | | | 1.08 ms |
| Decoding the page alone, JSON (277 KB) | | | | 0.98 ms |

What they show:

- Decoding the page is three quarters of the delivery: about 1 µs per
  event, in CBOR and in JSON alike. Replaying the log and answering the
  workflow's commands is the rest.
- The wasm module runs the delivery as fast as native code, so the cost is
  the decoding itself, not the runtime.
- The codec's own parsing is a tenth of the decoding: the same page decodes
  into `serde::de::IgnoredAny` in 107 µs (CBOR) and 139 µs (JSON). The rest
  is building the events: allocating their IDs, names and payloads (a
  quarter of the time in a profile) and checking their strings' UTF-8.
  Decoding events without `#[serde(flatten)]` saved 6%, so the wire shape
  stays as the SDK stores events; a cheaper decode would borrow from the
  message instead of owning its strings.
- Against a World read of a 1,000-event log, which takes tens of
  milliseconds over the network, the core's cost stays small, but it grows
  with the log on every delivery.

