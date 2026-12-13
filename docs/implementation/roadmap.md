# Roadmap

Current evidence and open gates are in [`progress.md`](progress.md).

| Phase | Work | Status |
| --- | --- | --- |
| A | Independent baseline audit | Complete. |
| B | Identity, admission, runtime, delivery, and durable-port contracts | Consolidated on `f91d77d`; final verification pending. |
| C | Crash recovery, replay, idempotency, fencing, retention, and client recovery | Implemented behind backend-neutral ports; restart and conformance tests exist; full gate pending. |
| D | Production HTTP, SSE, and WebSocket composition | Core paths implemented; final authorization and carrier matrix audit pending. |
| E | Standard optional profiles | Partial. Capability absence is valid when accurately negotiated; claimed profiles must have handlers. Job operations and the RFC-to-handler reconciliation remain open. |
| F | Independent conformance, adversarial coverage, and benchmarks | Partial. In-repository Python peer and real process-restart fixture exist. Quiet comparative runs and independent external review remain. |
| G | RFC reconciliation and verified release candidate | Open. `scripts/verify.sh` has not passed as a whole on the final candidate. |
| H | Norte Code consumer study | Read-only study only; no Norte Code code or storage changes. |

## Required closing work

- Finish and test the `JobControl` profile without implementing a scheduler or
  host job policy in RAEP.
- Reconcile every core and optional operation, capability, error code, scope,
  schema, vector, and production handler; omit unsupported optional
  capabilities from negotiation.
- Audit only concrete duplicated runtime responsibilities in
  `SessionStore`, `raep-application`, and `raep-domain`.
- Run the full verification gate and stable comparative benchmarks.
- Publish the verified candidate and open a PR to `main`; leave merge to the
  user.
