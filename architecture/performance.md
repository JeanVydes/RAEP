# Performance

**Authoritative owner:** `benches/` and `docs/implementation/progress.md`
for recorded results.

## Method

Record for every measurement: exact commit, binary identity, build profile,
toolchain, hardware, operating system, runtime configuration, workload,
warm-up, sample count and raw observations. Compare equivalent workloads only,
and never present synthetic throughput as agent inference performance.

## Measured boundaries

Frame decode, frame validation, admission, idempotency lookup, sequence
allocation, journal append, publication, fanout, request correlation, replay
retrieval, reconnect, history pagination, concurrent sessions, memory, queue
occupancy, connection overhead, serialization and graceful shutdown.

Report median and tail distributions per boundary; never one aggregate
requests-per-second number.

## Properties under test

- Independent sessions progress without global serialization.
- Queues and memory are bounded.
- Synchronization is localized.
- Concurrent exact retries do not execute twice.
- Replay is bounded and never falls back to loading full history.
- Payloads are not copied unnecessarily.
- A slow consumer does not slow others.
- Shutdown is predictable.

## Baseline

The baseline is the `main` revision before this workstream
(`462d687c65903face0507422eddbdce8c58a92ec`), measured with the same toolchain
and workload, recorded in `docs/implementation/progress.md`.

## Targets

No arbitrary latency target is imposed before baseline evidence; regression
budgets are established after measurement.

## Honesty rule

Do not claim a performance improvement without comparable measurements. The
"global lock removed" claim is architectural and is stated as such until the
comparative benchmark is recorded.
