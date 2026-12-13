# Historical benchmarks: pre-2.0 protocol only

These observations are not measurements of the current draft. In particular,
changes to framing and admission prevent a direct comparison.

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

## Historical durable-journal measurements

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

Run the journal and production WebSocket groups with:

```bash
cargo bench -p raep-benches --bench delivery -- --noplot 'durable_session_journal_reference|production_loopback'
```

Recorded on **2026-12-12** at source revision **`cfcf32a`** with rustc
**1.100.1 (20ddd0171 2026-11-25)**, Debian Linux
`6.12.117+deb13-amd64`, AMD Ryzen 5 5500U with Radeon Graphics (12 logical
CPUs). The benchmark ran without concurrent Cargo builds or tests. Criterion
collected 10 samples per case; journal cases use 100 ms warm-up and 1 s target
measurement, and the WebSocket case uses 250 ms and 2 s. Values below are
Criterion's per-iteration slope estimate with its 95% confidence interval.
Raw samples and estimates remain under `target/criterion/` (ignored by Git).

### Cold recovery and fanout

Each recovery returns the same 5,000-event tail. The measured rows are therefore
5,000, 20,000 and 80,000 for 1, 4 and 16 concurrent recovery readers.

| Readers | Estimate (95% CI) | Rows read per iteration |
| ---: | ---: | ---: |
| 1 | 15.070 ms (14.636–15.608) | 5,000 |
| 4 | 47.982 ms (47.263–48.757) | 20,000 |
| 16 | 182.145 ms (179.423–185.135) | 80,000 |

This shows linear read amplification when each observer independently
recovers the full journal tail. Production live observers use the shared
session projection after one session recovery; `integrated_live_wake` below
measures that path.

### Mixed session rates

Each iteration appends four events and then reads a bounded recovery tail for
each observer. The session distribution is one hot session plus lower-rate
sessions.

| Sessions | Readers | Estimate (95% CI) |
| ---: | ---: | ---: |
| 1 | 1 | 282.712 µs (280.749–283.661) |
| 1 | 4 | 1.083 ms (1.079–1.088) |
| 1 | 16 | 4.374 ms (4.210–4.652) |
| 8 | 1 | 294.035 µs (290.477–297.922) |
| 8 | 4 | 575.829 µs (565.408–590.255) |
| 8 | 16 | 1.770 ms (1.748–1.793) |
| 32 | 1 | 292.424 µs (290.264–296.243) |
| 32 | 4 | 599.226 µs (583.983–620.234) |
| 32 | 16 | 888.767 µs (878.828–898.678) |

The in-memory reference uses one internal mutex, so these results include its
serialization across independent sessions. They measure the RAEP port shape
and read amplification; they do not estimate the concurrency of an external
host implementation.

### Serialization and live fanout

| Workload | Estimate (95% CI) |
| --- | ---: |
| Encode 5,000 envelopes | 7.188 ms (7.176–7.206) |
| Decode 5,000 envelopes | 10.368 ms (10.026–10.849) |
| Integrated publication, 1 observer | 77.528 µs (64.063–86.658) |
| Integrated publication, 4 observers | 135.081 µs (121.894–140.304) |
| Integrated publication, 16 observers | 319.543 µs (238.120–364.575) |

The live path includes durable-port calls to the reference implementation,
projection update and observer wakeup. No performance claim is made against a
production backend. Host deployments must run equivalent workloads against
their own storage implementation.

The production loopback case exercises one WebSocket submit, sequenced
acceptance and observation, client correlation and ACK round trip:

| Workload | Estimate (95% CI) |
| --- | ---: |
| WebSocket submit/observe/ACK | 44.472 ms (44.023–44.873) |

The cold recovery costs rise with observer count because every recovery reads
the same journal tail. Live wakeups use the recovered per-session projection
instead. In the mixed workload, spreading observers across 32 sessions lowers
the measured tail-read cost relative to a single hot session, but the reference
implementation still uses one internal mutex. These are architectural
comparison measurements for the port shape, not a production storage SLA or a
performance claim against `main`.

## Interpreting

- These workloads measure protocol mechanisms, not model inference.
- `publication/10000` includes creation of a 10,000-event replay window.
- `replay/10000` returns the full window into a `Vec`; production recovery is
  byte and item bounded by the durable port.
