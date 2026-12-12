# Benchmarks

## Running

```bash
cargo bench -p raep-benches
```

Criterion writes estimates and plots under `target/criterion/`.

## Historical protocol baseline

The following run predates the durable-port boundary correction. It measures
only protocol primitives and remains useful as a historical reference.

- **Date:** 2026-12-10
- **Commit:** working tree on `refactor/raep-protocol-infrastructure` (base
  `462d687c65903face0507422eddbdce8c58a92ec`)
- **Toolchain:** rustc 1.101.0-nightly (76456a688 2026-10-25)
- **Hardware:** Intel Core i5-11400, 12 threads
- **OS:** Linux x86_64

| Benchmark | Median |
| --- | ---: |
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

There is no comparable pre-change `main` run for most workloads, so no
performance improvement is inferred from this table.

## Backend-neutral journal workloads

The `durable_session_journal_reference` group exercises the public
`DurableSessionJournal` contract through the `raep-memory` reference
implementation. It does not measure production storage durability or claim
that `raep-memory` is suitable for deployment.

The workload covers:

- recovery of 5,000 events with 1, 4 and 16 concurrent observers;
- mixed writes across 1, 8 and 32 sessions with 1, 4 and 16 recovery readers;
- JSON serialization and parsing of 5,000 representative wire events;
- production `SessionHandle` publication after 1, 4 and 16 observers arm
  their waits, including journal calls, projection updates and wakeups.

Criterion sample output records scanned rows, recovery calls, writes and
deliveries to make read amplification visible as observer and session counts
change. The reference implementation uses short in-memory critical sections;
its lock contention is a reference baseline rather than a proxy for a host
backend. Every host should run the reusable storage conformance suite and
measure its own implementation with equivalent workloads.

Run only this group with:

```bash
cargo bench -p raep-benches --bench delivery -- durable_session_journal_reference
```

Recorded on **2026-12-12** with rustc **1.100.1**, Debian Linux
`6.12.117+deb13-amd64`, AMD Ryzen 5 5500U with Radeon Graphics. Criterion used
10 samples, 100 ms warm-up and 1 s measurement per case. Medians are shown;
Criterion's raw data and confidence intervals are retained under
`target/criterion/` (ignored by Git).

### Cold recovery and fanout

Each recovery returns the same 5,000-event tail. The measured rows are therefore
5,000, 20,000 and 80,000 for 1, 4 and 16 concurrent recovery readers.

| Readers | Median | Rows read per iteration |
| ---: | ---: | ---: |
| 1 | 17.150 ms | 5,000 |
| 4 | 57.479 ms | 20,000 |
| 16 | 210.083 ms | 80,000 |

This shows linear read amplification when each observer independently
recovers the full journal tail. Production live observers use the shared
session projection after one session recovery; `integrated_live_wake` below
measures that path.

### Mixed session rates

Each iteration appends four events and then reads a bounded recovery tail for
each observer. The session distribution is one hot session plus lower-rate
sessions.

| Sessions | Readers | Median |
| ---: | ---: | ---: |
| 1 | 1 | 0.358 ms |
| 1 | 4 | 1.274 ms |
| 1 | 16 | 5.060 ms |
| 8 | 1 | 0.350 ms |
| 8 | 4 | 0.676 ms |
| 8 | 16 | 2.048 ms |
| 32 | 1 | 0.338 ms |
| 32 | 4 | 0.667 ms |
| 32 | 16 | 1.106 ms |

The in-memory reference uses one internal mutex, so these results include its
serialization across independent sessions. They measure the RAEP port shape
and read amplification; they do not estimate the concurrency of an external
host implementation.

### Serialization and live fanout

| Workload | Median |
| --- | ---: |
| Encode 5,000 envelopes | 8.129 ms |
| Decode 5,000 envelopes | 11.841 ms |
| Integrated publication, 1 observer | 0.070 ms |
| Integrated publication, 4 observers | 0.140 ms |
| Integrated publication, 16 observers | 0.259 ms |

The live path includes durable-port calls to the reference implementation,
projection update and observer wakeup. No performance claim is made against a
production backend. Host deployments must run equivalent workloads against
their own storage implementation.

## Interpreting

- These workloads measure protocol mechanisms, not model inference.
- `publication/10000` includes creation of a 10,000-event replay window.
- `replay/10000` returns the full window into a `Vec`; production recovery is
  byte and item bounded by the durable port.
