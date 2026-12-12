# Benchmarks

## Running

```bash
cargo bench -p raep-benches
```

Criterion writes raw estimates and plots under
`target/criterion/`; keep that directory when comparing runs.

## Recorded run (first, after the delivery rewrite)

- **Date:** 2026-12-10
- **Commit:** working tree on `refactor/raep-protocol-infrastructure` (base
  `462d687c65903face0507422eddbdce8c58a92ec`)
- **Toolchain:** rustc 1.101.0-nightly (76456a688 2026-10-25)
- **Profile:** `bench` (`opt-level = 3`, debug assertions off)
- **Hardware:** 11th Gen Intel(R) Core(TM) i5-11400 @ 2.60GHz, 12 threads
- **OS:** Linux 7.3.6-1-liquorix-amd64 x86_64
- **Configuration:** default workspace, criterion defaults (3 s warm-up,
  5 s measurement, 100 samples)

Median estimates (criterion lower/upper bounds in brackets):

| Benchmark | Median |
| --- | --- |
| sequencing/1000 | 206.17 ns |
| sequencing/10000 | 2.1378 µs |
| sequencing/100000 | 20.614 µs |
| publication/100 | 21.895 µs |
| publication/1000 | 259.52 µs |
| publication/10000 | 2.2925 ms |
| replay/100 | 17.168 µs |
| replay/1000 | 164.58 µs |
| replay/10000 | 5.9402 ms |
| admission/duplicate | 1.8936 µs |
| admission/conflict | 2.1862 µs |
| client/deliver | 200.88 ns |

## Baseline comparison

The pre-initiative `main` code cannot be benchmarked with these workloads
unchanged: `Sequencer::allocate` returned `u64` (saturating),
`ReplayWindow::acknowledge` took no consumer, and admission did not exist.
The comparable baseline is therefore only the sequencing workload:

- Before: not recorded with criterion on `main` (the previous primitives had
  no benchmark suite).
- After: 206.17 ns per 1000 allocations (~206 ns each).

No performance claim is made from a comparison that does not exist. The
architectural claim - no global dispatcher lock, one lock per session, never
held across an await - is verified structurally
(`raep-http/tests/security.rs::sessions_do_not_share_a_lock`) and by code
review, not by these numbers.

## Durable journal workload

`durable_journal_delivery` exercises `raep-sqlite::SqliteStore` with the
production `JournalStore` append and replay methods. It uses an on-disk WAL
database, `synchronous=FULL`, a two-thread Tokio runtime, and the same single
SQLite worker/serialized handle used by the durable adapter. The cold-replay
case reads 5,000 retained events in bounded pages concurrently for 1, 4 and 16
observers. Its measured tuple also records total rows and page reads; each
observer should read 5,000 rows in 21 pages (20 full/partial pages plus the
empty high-water check). The mixed cases commit four individual events per
iteration across 1, 8 or 32 sessions, with half of the writes directed to one
hot session and the rest spread over lower-rate sessions; 1, 4 or 16 observers
then read the hot stream and assigned lower-rate streams. The intentionally
small iteration keeps this FULL-sync workload practical while preserving
per-append durability cost. Page and row counts are included in the benchmark
result to expose read amplification as the observer count grows. Separate
encode/decode cases serialize or parse 5,000 representative envelopes in
memory, while `integrated_live_wake` calls the production `SessionHandle`
durable publish path after 1, 4 or 16 observers have armed their event waits.
It counts successful deliveries and includes journal serialization, commit,
projection update and observer wakeup in the measured publication.

These are durable adapter costs, not a whole network-carrier benchmark. Live
HTTP/WebSocket observers consume the bounded in-process session projection;
SQLite reads occur on initial journal recovery and pending-execution
reconciliation. This workload measures the backing journal's cold recovery,
per-observer read cost and contention with mixed session writes. Run only this
group with:

```bash
cargo bench -p raep-benches --bench delivery -- durable_journal_delivery
```

No performance conclusion is valid until the resulting Criterion estimates,
raw data, hardware, OS and Rust toolchain are recorded together. The durable
results are intentionally kept separate from the older in-memory measurements
above.

## Interpreting

- These are protocol mechanism costs, not agent inference performance.
- `publication/10000` includes allocating a 10 000-event replay window each
  iteration; it measures the emit path, not just the sequence allocation.
- `replay/10000` returns the full window into a `Vec`; the byte-bounded
  production path uses the journal port's `read_after`, not this call.
