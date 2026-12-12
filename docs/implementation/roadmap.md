# Roadmap

Current state and verification evidence are in [`progress.md`](progress.md).

| Phase | Work | Status |
| --- | --- | --- |
| A | Independent baseline audit | Complete. |
| B | Identity, admission, runtime and delivery contracts | Integrated for the supported core path. |
| C | Replay, idempotency, client recovery and durable session contract | Backend-neutral port refactor in progress; process crash recovery and conformance checks pass, full gate pending. |
| D | Production HTTP, SSE and WebSocket composition | Core supported operations integrated; targeted command supervision, replay and authorization checks exist. |
| E | Standard profile handlers | Open. Several advertised profiles still need handlers or precise RFC dispositions. |
| F | Independent conformance, adversarial coverage and benchmarks | Partial. Private process fixture and reusable port suite exist; independent peers, broad fault injection and new benchmark measurements remain. |
| G | RFC reconciliation, generated contracts and verified checkpoint | Partial. Final registry/RFC audit and authoritative verification remain. |
| H | Norte Code consumer study | Read-only study documented; no integration or migration was requested. |

## Open requirements

- Implement or explicitly disposition every advertised standard profile and
  operation. Do not advertise capabilities without handlers.
- Reconcile the full RFC against server behavior, schemas, vectors and the
  generated frame index.
- Obtain interoperability reports from independently implemented peers.
- Expand fault injection for crash boundaries, lease takeover, ambiguous
  writes, retention expiry, observer failures, slow storage and authority
  changes.
- Run and record the backend-neutral journal and multi-observer benchmarks.
  Host deployments must also measure their own storage implementation.
- Run `scripts/verify.sh` after the final edits and push a reviewable feature
  checkpoint. Keep the candidate out of `main` until all acceptance criteria
  are closed.
