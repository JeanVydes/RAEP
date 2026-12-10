# Progress

This file records what is actually integrated and verified. Every claim below
is backed by a commit and a command that was run.

## Independent audit of checkpoint 2 (`e985ca6`)

An external audit rejected the checkpoint's completion claim. Six independent
read-only investigations confirmed every claim it made and found additional
defects. The most important: `ProtocolServer` composed none of the mechanisms
it documented, the HTTP command handler returned `202 accepted` without
executing anything, the WebSocket loop re-sent `HELLO` instead of dispatching,
authentication was disconnected from the carriers, and the conformance suite
drove separate internal objects rather than a running server.

## Continuation

Baseline: `e985ca662cfd472a94bada66500a114055575013`. The five original
commits are preserved; nothing was rewritten.

### Integrated and verified

- **raep-core**: admission never exceeds capacity; real indeterminate
  lifecycle with exclusive settlement; FIFO terminal eviction; caught-up
  replay cursor; resume preserves the consumer bound; typed exhaustion;
  bounded replay by items and bytes while iterating.
- **raep-memory**: volatile journal declared honestly; `NonZeroUsize` capacity;
  authoritative durable high-water; all-or-nothing batch append; checked
  fencing tokens, foreign-lease refusal, expired takeover, absolute deadlines;
  bounded page work; one artifact contract with explicit ranges.
- **raep-server**: bounded session directory with one lock per session; a
  single `dispatch` entry; generic runtime capability composition with an
  explicit unsupported default; generation-bound takeover reservations; a
  superseded controller is demoted; controlling requires a controller
  attachment; production-path acceptance tests.
- **raep-http**: mandatory authentication on commands, WebSocket and SSE;
  per-operation authorization; dispatch instead of the false-success `202`;
  SSE replay/high-water under one lock with explicit truncation events.
- **raep-types**: validated `Cursor` decoding; namespace grammar; bounded and
  local-only schema references; forward-compatible presentation decoding with a
  reachable fallback; bounded metadata, title, labels and total bytes;
  `ValidatedView`; the full 26-limit handshake registry.
- **raep-client**: asynchronous carrier; generation-aware stream identity;
  content-digest duplicate detection; unsequenced frames are not gaps;
  correlation backpressure with no silent loss.
- **raep-transport**: SSE decoder bounded during accumulation, linear scan,
  explicit UTF-8 errors, retry+data preserved, uniform line endings, envelope
  consistency, trailing record reporting, and `feed_partial` so a failure never
  discards decoded records.
- **raep-ports**: typed execution observations with derived terminality;
  opaque unknown states never acquire authority; retry, reconcile and
  do-not-retry are distinct; one owner each for authorization, fencing leases
  and artifacts.
- **Principal identity**: `Principal::subject_key` is the single owner of the
  subject encoding (length-prefixed tenant), reused by every layer.
- **Spec tooling**: `registry_check.py` fails on real drift and reports honest
  gaps as NOTES; `verify.sh` fails when the MSRV gate cannot run.

### Operational evidence

`raep-conformance/tests/black_box.rs` launches the reference server on an
ephemeral port and drives it with a real WebSocket client and real HTTP/SSE
requests. It found and now covers three production defects (authorization
header vs credential, frame id used as an attachment, replayed receipt without
its sequence, and no bridge from the session stream to observers).

### Verification

`scripts/verify.sh` is the authoritative entry point: fmt, check, clippy
(`-D warnings`), tests, doc tests, no-default-features tests, the MSRV check on
1.89.0, the dependency graph, schema/vector validation, frame index freshness,
registry consistency and link checking. Latest run: all gates passed,
212 workspace tests passing, 0 failing.

### Remaining work (open, not claimed complete)

- Runtime execution is owned by the deployment adapter: `dispatch` admits,
  records and publishes, but no in-tree adapter drives
  `ExecutionControl`/`ExecutionObservationPort` end to end.
- Standard-profile handlers are only partly operational: history pagination,
  extensions/descriptors, presentation, configuration, artifacts, approvals,
  relationships, models, management, multimodal, realtime, portability,
  scheduling and federation still lack executable handlers.
- The RFC modernization is in progress: the runtime boundary and the
  provisional stability are now stated honestly, and the remaining
  inference-oriented sections still need reconciliation.
- Durable deployment: only the volatile in-memory journal exists.
- No benchmark comparison against `main` has been recorded, so no performance
  improvement is claimed.
- The RFC stability criterion (two independent servers and clients) is unmet.
