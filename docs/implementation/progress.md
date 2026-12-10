# Progress

This file records what is actually integrated and verified, not what is planned.
Every claim below is backed by a commit and a command that was run.

## Independent audit of checkpoint 2 (`e985ca6`)

An external audit rejected the checkpoint's completion claim. Six independent
read-only investigations confirmed every claim it made and found additional
defects. The most important: `ProtocolServer` composed none of the mechanisms
it documented, the HTTP command handler returned `202 accepted` without
executing anything, the WebSocket loop re-sent `HELLO` instead of dispatching,
authentication was disconnected from the carriers, and the conformance suite
drove separate internal objects rather than a running server.

The audit's full findings are the input to the continuation below.

## Continuation: integrated work on `refactor/raep-protocol-infrastructure`

Baseline of this continuation: `e985ca662cfd472a94bada66500a114055575013`.
The five original commits are preserved; nothing was rewritten.

### Corrected mechanisms

- **raep-core**: admission never exceeds capacity (`AdmissionSaturated`); the
  reservation lifecycle has a real `Indeterminate` outcome and exclusive
  settlement; eviction is FIFO over terminal entries; a caught-up replay cursor
  at `u64::MAX` is an empty success; resume preserves the consumer bound;
  sequence exhaustion is typed; bounded replay enforces item and byte limits
  while iterating.
- **raep-memory**: the journal declares itself volatile instead of durable;
  capacity is `NonZeroUsize`; the high-water mark is authoritative and survives
  eviction; batch appends are all-or-nothing; ownership uses checked fencing
  tokens, refuses unexpired foreign leases, grants expired takeover with a
  greater token and stores an absolute deadline.
- **raep-server**: `ProtocolServer` is a bounded session directory with one lock
  per session; a single `dispatch` entry validates version, principal expiry,
  supported operation, resource, attachment authority and admission before
  executing; runtime capabilities are composed generically with an explicit
  `Unsupported` default; attachment reservations are bound to one authority
  transition (no ABA) and a superseded controller is demoted to observer.
- **raep-http**: commands, WebSocket and SSE authenticate through a mandatory
  authenticator, authorize per operation and call dispatch. The false-success
  `202` path is gone. SSE captures replay and high-water under one session lock
  and emits an explicit `REPLAY_UNAVAILABLE` on a gap.
- **raep-types**: `Cursor` deserialization is validated; extension namespaces
  use the documented grammar; schema references reject protocol-relative
  targets with bounded depth and incremental size measurement; an unknown
  presentation component decodes to `Unknown` so the view fallback stays
  reachable; view metadata, title, labels and total bytes are bounded; views
  decode only through `ValidatedView`.
- **raep-client**: the carrier is asynchronous without selecting an executor;
  stream acceptance takes the generation; duplicates are detected by content
  digest in the bounded window; unsequenced frames are not gaps; correlation
  reports backpressure and a failed send leaves nothing pending.
- **raep-transport**: the SSE decoder enforces its bound while accumulating,
  scans linearly, rejects invalid UTF-8 explicitly, keeps retry+data, handles
  LF/CRLF/CR uniformly, checks id/event against the envelope, reports a trailing
  partial record, and lets a record exactly at the bound complete.
- **raep-ports**: execution observations carry the authoritative typed
  lifecycle; terminality is derived, never runtime-supplied; unknown states stay
  opaque and never acquire authority; an unknown outcome is reconciled, never
  retried blindly.

### Operational evidence

- `raep-conformance/tests/black_box.rs` launches the reference server on an
  ephemeral port and drives it with a real WebSocket client and real HTTP/SSE
  requests: attach, execute, unsupported operation, typed HTTP errors,
  authentication refusal, duplicate suppression and stream observation. It
  found three production defects that were then fixed (header vs credential,
  frame id used as attachment, missing sequence in a replayed receipt and no
  bridge from the session stream to observers).
- `raep-server/tests/acceptance.rs` covers controller/observer authority,
  duplicate suppression, unsupported operations, independent sessions and the
  session bound through the public dispatch entry.
- `raep-server/tests/attachments.rs` covers stale reservations, superseded
  controllers, capacity and closure.

### Verification

`scripts/verify.sh` is the authoritative entry point. It runs fmt, check,
clippy (`-D warnings`), tests, doc tests, no-default-features tests, the MSRV
check on 1.89.0, the dependency graph check, schema/vector validation, the frame
index freshness check, registry consistency and link checking. A skipped MSRV
gate now fails unless explicitly waived, and the final line then says the gate
was waived.

Workspace test count at the latest run: 207 passing, 0 failing.

### Remaining work (open, not claimed complete)

- Runtime execution is still owned by the deployment adapter: `dispatch`
  records admission and publication, but no in-tree adapter drives
  `ExecutionControl`/`ExecutionObservationPort` end to end.
- Standard profiles are still wire data models without operational handlers:
  history pagination, extensions/descriptors, presentation, configuration,
  artifacts, approvals, relationships, models, management, multimodal,
  realtime, portability, scheduling and federation.
- The RFC has not yet been modernized to the implemented protocol; it remains
  the inference-oriented document while the implementation follows the
  architecture documents.
- `registry_check.py` reports honest gaps as NOTES (RFC frames without a typed
  Rust payload, RFC error codes without a production path, RFC scopes not named
  by the HTTP layer).
- Durable deployment: only the volatile in-memory journal exists; a persistent
  adapter has not been implemented.
- No benchmark comparison against `main` has been recorded, so no performance
  improvement is claimed.
- The RFC stability criterion (two independent servers and clients) is unmet.
