# Roadmap

Workstreams of the protocol-generalization initiative, in dependency order.
Status detail is in [`progress.md`](progress.md); the table below is a
dependency map, not a claim of completion.

## Corrective continuation after the checkpoint audit

The published checkpoint `e985ca6` was audited and rejected. The corrective
work runs in this order; a later phase does not close an earlier one.

| Phase | Work | Status |
| --- | --- | --- |
| A | Independent baseline audit (six lanes) | done: every claim confirmed |
| B | Shared contracts: identity, admission lifecycle, runtime boundary, delivery ownership | done |
| C1 | Core mechanisms: idempotency, replay, journal, fencing | done |
| C2 | Attachment authority and principal identity | done |
| C3 | Runtime capability contracts and typed observations | done for the contracts; execution adapters remain |
| C4 | Client and transport codecs | done |
| D | Operational server composition: one dispatch path, real carriers | done for the core path; runtime execution adapters remain |
| E | Standard profile handlers | in progress: most profiles have no executable handler |
| F | Independent acceptance: black-box conformance, security, fault injection, benchmarks | black-box carriers done; benchmarks not done |
| G | RFC reconciliation, generated contracts, verified checkpoint | in progress: RFC partially modernized |

## Original foundation (preserved)

The architectural work of the original initiative is retained: runtime
capability contracts instead of a mandatory inference coordinator, independent
identity domains, delivery separated from execution, admission as the single
operation boundary, per-consumer acknowledgement, and the reference consumer
study. What changed is that these mechanisms are now integrated and verified
rather than declared.

## Open requirements

- Runtime execution adapter driving the capability ports end to end.
- Executable handlers for the standard profiles (history pagination,
  extensions, presentation, configuration, artifacts, approvals,
  relationships, models, management, multimodal, realtime, portability,
  scheduling, federation).
- Complete RFC modernization.
- Durable (persistent) deployment adapter and restart-recovery evidence.
- Comparable benchmarks against `main`, with no performance claim before that.
