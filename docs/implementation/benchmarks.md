# RAEP 2.0 benchmarks

Current protocol baseline: [`fa9c106e0eda1b035c51c9f38a03614683a69d53`](https://github.com/JeanVydes/RAEP/commit/fa9c106e0eda1b035c51c9f38a03614683a69d53), 2026-12-13 UTC. This is a pinned baseline, not a measurement of every later commit. See the [raw samples and estimates](benchmarks-fa9c106.json) and the [workload definitions](https://github.com/JeanVydes/RAEP/blob/fa9c106e0eda1b035c51c9f38a03614683a69d53/benches/README.md).

## Reproduce

```sh
git switch --detach fa9c106e0eda1b035c51c9f38a03614683a69d53
cargo bench --locked -p raep-benches --bench delivery -- --test
cargo bench --locked -p raep-benches --bench delivery -- --noplot --save-baseline raep-fa9c106
```

The first invocation checks all 37 workloads but does not time them. Use a clean
checkout, an isolated Cargo target, the same toolchain and a quiescent machine
for comparisons. The recorded run used an AMD Ryzen 5 5500U (12 logical CPUs),
Debian x86-64 / Linux `6.12.117+deb13-amd64`, Rust `1.100.1`, and the optimized
bench profile with default features. Criterion 0.5.1 gathered ten samples per
workload, with 250 ms warmup and a two-second measurement target (extended
where needed). The asynchronous harness used four Tokio workers. Power policy
was not recorded. System 1/5/15-minute loads were 6.44/14.26/23.03 before
measurement and 3.69/11.10/21.00 after: do not use small differences against
this run as evidence of a regression or an improvement.

## Results

Each estimate is Criterion's per-iteration slope, or its mean for flat sampling,
with a 95% confidence interval. The median and p95 below describe the **ten
normalized batch means** (`sample time / sample iterations`); they are not
per-request tail latency or an SLA. Throughput, when available, is calculated
from the same timed work unit and estimate.

| Workload | Estimate | 95% CI | Sample median | Sample p95 | Throughput |
| --- | ---: | --- | ---: | ---: | ---: |
| `admission/canonical_receipt` | 1.047 µs | 1.037 µs – 1.062 µs | 1.042 µs | 1.092 µs | – |
| `admission/conflict` | 304.342 ns | 302.175 ns – 307.043 ns | 305.273 ns | 311.839 ns | – |
| `admission/in_flight` | 324.312 ns | 322.386 ns – 327.188 ns | 324.718 ns | 336.555 ns | – |
| `admission/replayed` | 365.812 ns | 352.671 ns – 385.110 ns | 358.322 ns | 390.306 ns | – |
| `client/accept_confirm_1000` | 548.635 µs | 513.390 µs – 604.468 µs | 534.961 µs | 651.664 µs | 1,822,705 ops/s |
| `codec/decode_5000` | 13.370 ms | 13.101 ms – 13.742 ms | 13.644 ms | 14.033 ms | 142.6 MiB/s |
| `codec/encode_5000` | 3.459 ms | 3.361 ms – 3.695 ms | 3.588 ms | 4.743 ms | 551.1 MiB/s |
| `memory_journal/append_retained_256` | 3.936 µs | 3.908 µs – 3.979 µs | 3.956 µs | 4.342 µs | – |
| `memory_journal/mixed_4_writes/1_sessions/16_reads` | 4.275 ms | 4.256 ms – 4.306 ms | 4.319 ms | 4.419 ms | – |
| `memory_journal/mixed_4_writes/1_sessions/1_reads` | 285.357 µs | 282.802 µs – 286.755 µs | 285.243 µs | 294.659 µs | – |
| `memory_journal/mixed_4_writes/1_sessions/4_reads` | 1.127 ms | 1.090 ms – 1.157 ms | 1.093 ms | 1.171 ms | – |
| `memory_journal/mixed_4_writes/32_sessions/16_reads` | 5.737 ms | 5.679 ms – 5.784 ms | 5.742 ms | 5.825 ms | – |
| `memory_journal/mixed_4_writes/32_sessions/1_reads` | 349.064 µs | 347.110 µs – 353.107 µs | 353.994 µs | 369.888 µs | – |
| `memory_journal/mixed_4_writes/32_sessions/4_reads` | 1.309 ms | 1.278 ms – 1.351 ms | 1.281 ms | 1.365 ms | – |
| `memory_journal/mixed_4_writes/8_sessions/16_reads` | 5.234 ms | 5.118 ms – 5.316 ms | 5.138 ms | 5.369 ms | – |
| `memory_journal/mixed_4_writes/8_sessions/1_reads` | 322.734 µs | 314.638 µs – 327.852 µs | 315.874 µs | 332.775 µs | – |
| `memory_journal/mixed_4_writes/8_sessions/4_reads` | 1.242 ms | 1.218 ms – 1.252 ms | 1.250 ms | 1.255 ms | – |
| `memory_journal/recover_5000/16_readers` | 132.521 ms | 128.373 ms – 136.967 ms | 132.126 ms | 143.137 ms | 603,678 ops/s |
| `memory_journal/recover_5000/1_readers` | 9.063 ms | 8.975 ms – 9.159 ms | 9.089 ms | 10.054 ms | 551,686 ops/s |
| `memory_journal/recover_5000/4_readers` | 32.736 ms | 31.849 ms – 33.372 ms | 33.162 ms | 34.260 ms | 610,953 ops/s |
| `publication/100` | 167.815 µs | 162.699 µs – 171.469 µs | 162.717 µs | 173.118 µs | 595,894 ops/s |
| `publication/1000` | 1.710 ms | 1.666 ms – 1.782 ms | 1.709 ms | 1.855 ms | 584,764 ops/s |
| `publication/10000` | 21.900 ms | 21.656 ms – 22.044 ms | 21.944 ms | 22.274 ms | 456,623 ops/s |
| `replay/100` | 42.576 µs | 40.269 µs – 43.960 µs | 40.554 µs | 45.374 µs | 2,348,740 ops/s |
| `replay/1000` | 447.018 µs | 429.564 µs – 475.577 µs | 476.748 µs | 553.494 µs | 2,237,047 ops/s |
| `replay/10000` | 15.712 ms | 15.084 ms – 16.089 ms | 15.304 ms | 16.296 ms | 636,445 ops/s |
| `sequencing/1000` | 570.692 ns | 564.798 ns – 577.335 ns | 575.606 ns | 601.707 ns | 1,752,259,007 ops/s |
| `sequencing/10000` | 5.700 µs | 5.653 µs – 5.738 µs | 5.738 µs | 5.841 µs | 1,754,305,286 ops/s |
| `sequencing/100000` | 56.962 µs | 56.774 µs – 57.303 µs | 57.050 µs | 57.777 µs | 1,755,556,100 ops/s |
| `validation/invalid` | 92.096 ns | 91.591 ns – 92.694 ns | 91.994 ns | 93.487 ns | – |
| `validation/valid` | 101.462 ns | 99.580 ns – 103.530 ns | 101.349 ns | 104.688 ns | – |
| `websocket_loopback/concurrent_8_sessions` | 44.420 ms | 44.195 ms – 44.628 ms | 44.438 ms | 44.844 ms | – |
| `websocket_loopback/discover_round_trip` | 114.589 µs | 110.957 µs – 119.756 µs | 114.693 µs | 122.118 µs | – |
| `websocket_loopback/fanout_16_observers` | 45.299 ms | 44.903 ms – 45.599 ms | 45.256 ms | 45.903 ms | – |
| `websocket_loopback/fanout_1_observer` | 44.173 ms | 43.822 ms – 44.601 ms | 43.995 ms | 44.918 ms | – |
| `websocket_loopback/fanout_4_observers` | 45.142 ms | 44.769 ms – 45.548 ms | 44.913 ms | 45.833 ms | – |
| `websocket_loopback/submit_stream_ack` | 44.297 ms | 43.616 ms – 45.061 ms | 44.018 ms | 46.412 ms | – |

## Scope and limits

- Encoding, decoding, validation, admission, sequence allocation, publication,
  replay, and cursor confirmation are separate benchmarks. The cursor case
  does **not** measure assembling message content.
- Loopback exercises real TCP WebSocket framing, client and server dispatch,
  the deterministic reference host, seven confirmed observations for submit,
  and the local ACK write; setup, negotiation and shutdown are excluded.
  The submit/fanout results include host/observer-poll scheduling and cannot
  isolate wire time or provider latency. The eight-session result is the
  elapsed time for the group, not the latency of an individual session.
- Journal append and recovery use the in-memory reference: no disk, restart,
  database or production backend performance claim. The replay microbenchmark
  copies items from an already populated window.
- Fanout and the bounded slow-reader correctness test are different: CI also
  exercises a slow reader receiving 5,000 ordered observations without loss.
  These 37 measurements do not quantify stalled-reader tail latency or peak
  memory. The six supplemental measurements below isolate framing, assembly
  and confirmation pressure; they do not establish a socket tail-latency SLA.

## Closing supplement: assembly, framing and confirmation pressure

Six new workloads only, measured on [`626895d`](https://github.com/JeanVydes/RAEP/commit/626895d85fd07a35c16c856500e3ec820f7a773a)
with the same toolchain and Criterion settings. See the
[raw samples and estimates](benchmarks-supplement-626895d.json).

```sh
cargo bench --locked -p raep-benches --bench delivery -- 'v2/supplement' --test
cargo bench --locked -p raep-benches --bench delivery -- 'v2/supplement' --noplot --save-baseline raep-product-supplement-626895d
```

Command start/end loads (1/5/15 min): [63.26, 81.55, 59.17] /
[28.32, 67.81, 55.95]. Treat these as measurements under
load, not a comparison baseline. The 37 earlier cases were not rerun.

| Workload | Estimate | 95% CI | Sample median | Sample p95 | Throughput |
| --- | ---: | --- | ---: | ---: | ---: |
| `assembly/utf8_1024_deltas` | 57.970 µs | 50.215 µs – 66.896 µs | 54.256 µs | 74.701 µs | 269.57 MiB/s |
| `assembly/utf8_16_deltas` | 1.809 µs | 1.703 µs – 1.896 µs | 1.723 µs | 1.916 µs | 8,638.69 MiB/s |
| `backpressure/window_1` | 473.411 µs | 416.821 µs – 536.829 µs | 473.659 µs | 718.421 µs | 2,163,024 work units/s |
| `backpressure/window_64` | 465.963 µs | 451.111 µs – 485.783 µs | 469.353 µs | 503.190 µs | 2,197,601 work units/s |
| `framing/sse_record_roundtrip` | 3.824 µs | 3.472 µs – 4.080 µs | 3.689 µs | 4.220 µs | 261,483 work units/s |
| `framing/ws_text_roundtrip` | 4.268 µs | 3.890 µs – 4.751 µs | 4.056 µs | 4.800 µs | 234,279 work units/s |

- Assembly applies the public `raep_reference::MessageAssembler` to prepared `Processed`
  events. Both cases assemble 16,386 UTF-8 bytes; only the number of deltas
  changes. Socket I/O, correlation, application rendering and ACK are not
  timed here.
- Confirmation pressure fills a window of 1 or 64 entries with 1,024 events
  per iteration. The workload verifies refusal at capacity, one confirmation,
  and successful retry at the same sequence. It measures bounded local
  consumer bookkeeping, not time a network reader waits or network bandwidth.
- Framing is one equal-payload WS text or SSE record codec round trip,
  excluding WebSocket binary headers, HTTP chunking, sockets, TLS and the host.
  The executable carrier tests cover slow readers, reconnect, explicit replay
  rejection, the bounded HTTP response slot and no repeated effect.
