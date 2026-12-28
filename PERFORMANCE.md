# Performance

What the core costs per call and per delivery, natively and as its wasm
module in Node, Bun, workerd and Go (wazero). The native numbers come from
`cargo bench -p workflow-sdk-rs-ffi --features json`. The wasm numbers come
from the probes that `hosts/` held until 5e914b4 (`git show 5e914b4:hosts`): a
JavaScript probe replaying the delivery vectors and a Go host replaying a
step delivery on go-workflow's test World.

## Calls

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

## Long replay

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

## Reading messages

Taken on 2026-12-27, replaying in Node 24 the messages the JavaScript SDK
exchanged with the core for two workflows on a local World: 20 steps at once,
and 10 steps in turn. Times are what one run spends in the module.

| | 20 at once | 10 in turn |
|---|---|---|
| Before | 1.68 ms | 0.77 ms |
| After | 1.05 ms | 0.53 ms |

Between the two, a host describes its World and registry once instead of in
every `DeliveryStart`, the core reads CBOR in one pass without buffering
tagged enums and events, and the module keeps lists of free small blocks in
front of its allocator. The module is 3.9 MB, from 3.8 MB. In go-workflow a
run of 10 steps in turn takes 11% less time and one of 20 at once 8% less.

## World rules

Taken on 2026-12-24 on the same machine. A World decides an inline step's
first `step_started`, with its input, and its `step_completed`, in band,
through a rules session, answering reads from memory with records that
keep no payloads, as go-workflow's Worlds do. Times are per step (two
calls): `BenchmarkRulesStep` in `go/core` for Go and `cargo bench -p
workflow-sdk-rs-ffi --bench rules` natively, where "session" is the time
in the rules session's calls over CBOR and "machine" the machine alone.

| Step payload | Rounds | Reads | Go, wazero | Go allocations | Native, session | Native, machine |
|---|---|---|---|---|---|---|
| 100 B | 2 | 4 | 85 µs | 21 KB, 252 | 16.6 µs | 8.8 µs |
| 100 KB | 2 | 4 | 640 µs | 2.56 MB, 252 | 50.2 µs | 8.9 µs |
| 100 KB, as a reference | 2 | 4 | 93 µs | 20 KB, 266 | 17.4 µs | 9.2 µs |

The common writes each take one round of reads
(`crates/core/tests/world_rules_reads.rs`):

| Write | Reads |
|---|---|
| `run_created` | the run under any tag |
| `run_started` | the run |
| `step_created`, `step_started`, `step_completed`, `step_retrying` | the run, the step |
| `wait_created`, `wait_completed` | the run, the wait |
| `hook_created` | the run, the token, the hook's disposal, an earlier `hook_created` |
| `hook_received` | the run, the hook's disposal, the hook |
| `hook_disposed` | the run, the hook's disposal, the hook; then the token |
| `run_completed` | the run, its lock calls, its hooks |

An in-band batch of `step_created` costs the machine 4.2 µs for one event,
25 µs for 8 and 202 µs for 64: about 3.2 µs an event.

`scripts/build-wasm.sh` builds Go's module for size (`opt-level` "z",
1.9 MB) and JavaScript's for speed (2.4 MB). wazero compiles the whole module
when it loads, so without a cached one a process's first delivery finishes
after 0.57 s with Go's build and 0.87 s with the other. Once warm, go-workflow
runs of 10 and 100 steps in turn take about 22% longer with it (11.9 ms
against 9.8 ms, and 113 ms against 92 ms). JavaScript engines compile what
they call, so the smaller build starts no sooner there and makes the same
runs take 9% and 11% longer. Taken on 2026-12-28 on the local World.

The orchestrator keeps an index of the log, so a pass reads only the events
it asks about. A JavaScript run of 400 steps in turn spends 80 ms in the
module, against 240 ms when each pass read the whole log, and takes 469 ms
against 670 ms.

Compiling an earlier, 3.8 MB module for wazero takes 820 ms. `go/core` caches the
compiled module on disk, so a process's first delivery (compiling,
instantiating and deciding a run's first two writes) takes 27.5 ms when
another process compiled it before, against 820 ms without the cache
(`BenchmarkFirstDelivery`). A cache directory the process can't write to is
read from only when it holds a compiled module: a read-only one holding it
loads in 30 ms, and one holding none costs one compile, not a failed cached
compile and a second one (1.4 s against 2.2 s).

An instance's memory starts at 448 KiB (458,752 bytes): the module's
256 KiB stack, its data and the first pages of its heap. With Rust's
default 1 MiB stack for wasm, instances start at 1,216 KiB; the deepest
input the core reads needs under 64 KiB of stack
(`go/core/depth_test.go`). The memory only grows: the module's
allocator (Rust's default for `wasm32-unknown-unknown`, dlmalloc) reuses
memory freed in it, but WebAssembly memory is never given back. A delivery
grows it to five to nine times the payload bytes it holds: a delivery of a
thousand steps of small payloads to 3.3 MiB, of ten steps of 100 KiB to
5.3 MiB, of one step of 1 MiB to 9.2 MiB and of one of 4 MiB to 26 MiB.
`Instance.MemorySize` reports it, so a host can close an instance that grew
instead of keeping it for reuse.

What they show:

- Payloads are shared inside the core, so the machine costs the same
  whatever their size. Across the boundary a payload crosses once in the
  call and again in each of the decision's events, writes and result that
  hold it. In Go, copying and decoding those bytes is most of a large
  step's time; sent as references (see "Payload references" in
  `spec/world-rules.md`), a 100 KB step costs what a 100 B one does.
- The rest of a call is decoding and encoding its messages: the machine is
  about half of the session's time natively, and a small part of the Go
  time, most of which is the CBOR codec on both sides of the boundary.
- A batch decides each event on the writes of those before it in place,
  so an event costs the same however long the batch.

## Payload compression

Taken on 2026-12-25 on the same machine, while other work ran on it. The
native core compresses payloads with libzstd and the wasm module with its
host's zstd, both at level 3, as the Workflow SDK does. For 100 KB of
devalue text holding base64, which zstd shrinks by entropy coding alone:

| zstd | Compress | Decompress | Stored size |
|---|---|---|---|
| `node:zlib` (Node 24, libzstd) | 0.20 ms | 0.20 ms | 0.752 |
| klauspost/compress in Go | 0.21 ms | 0.08 ms | 0.752 |
| ruzstd inside the wasm module, for hosts without zstd | | 0.58 ms | |

A run of ten steps that each pass on 100 KB of base64 stores 1.47 MB of
events, through the port of the Workflow SDK's runtime to the core,
through go-workflow and through the SDK itself. On that run the module
spends 18 ms in its calls from JavaScript, 10 ms of them in the host's
zstd, and makes 19 compressions and 10 decompressions, where the SDK
makes 19 of each.
