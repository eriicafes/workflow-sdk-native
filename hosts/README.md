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
(cd js && npm install && node probe-node.mjs && bun probe-node.mjs && node probe-workerd.mjs)
```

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
| Whole step delivery on the test World | | | | 134 µs | |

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
