# Roadmap

Status is recorded in [`progress.md`](progress.md). This table tracks the
original correction and the active work required before merge.

| Phase | Work | Status |
| --- | --- | --- |
| A | Independent baseline audit | Done; the published implementation gaps were confirmed. |
| B | Shared contracts: identity, admission, runtime and delivery ownership | Done for the production core path. |
| C | Replay, idempotency, client recovery, ownership and durable journal | Integrated; the complete fault/restart matrix is still open. |
| D | Production runtime and HTTP/SSE/WebSocket composition | Integrated for supported core operations; bounded execution, backpressure and auth checks have targeted coverage. |
| E | Standard profile handlers | Open; many RFC profiles remain unimplemented. |
| F | Independent conformance, adversarial testing and benchmarks | Partial; black-box and restart tests exist, benchmark workload exists, but independent implementations and broad fault injection are missing. |
| G | RFC reconciliation, generated contracts and verified checkpoint | Partial; the core contract and generated frame index are current and the full local verification gate passes, but normative/profile reconciliation remains open. |
| H | Norte Code consumer study | Read-only study documented; no integration was requested or performed. |

## Open requirements

- Implement or explicitly disposition each advertised standard profile and
  operation; do not advertise capabilities without handlers.
- Reconcile the full RFC against the actual conformance behavior, schemas,
  vectors and generated frame index.
- Obtain interoperability reports from two independently implemented servers
  and clients.
- Expand adversarial and fault-injection coverage for crash points, lease
  expiry/takeover, ambiguous writes, observer failures, slow consumers and
  authority changes.
- Close the crash-after-runtime-acceptance-before-journal gap and add its
  process-failure test.
- Obtain external interoperability reports from independently implemented
  peers, then rerun `scripts/verify.sh` on the final candidate.
- Keep the candidate on its feature branch until these acceptance requirements
  pass; a green existing suite alone does not authorize merging.
