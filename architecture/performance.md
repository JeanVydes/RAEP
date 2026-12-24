# Measuring performance

Use `cargo bench --locked -p raep-benches`. Report the exact revision,
toolchain, profile, machine, configuration, workload, warm-up, sample count
and raw results. The [RAEP 3.0 report](../docs/implementation/benchmarks.md)
records each workload at its measured revision. Do not attribute those
samples to an unmeasured candidate.

Measure encoding and decoding, validation, reservation, dispatch, journal
append, sequencing, publication, fanout, replay, client processing and native
transport separately. Report median and tail latency, queue depth and peak
memory. Compare independent sessions under a stalled receiver with an
equivalent control workload. A microbenchmark cannot establish cross-process
delivery, agent inference speed or production storage durability. Do not
claim improvement across incompatible workloads.
