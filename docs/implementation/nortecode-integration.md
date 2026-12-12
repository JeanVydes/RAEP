# Norte Code integration study (read-only)

This document describes how a **future** integration of Norte Code onto the
modernized RAEP could work. It is documentation inside RAEP. Nothing here
modifies Norte Code or Norte, and none of it was executed.

## Inspected revision

- Norte Code `main` at `91c482f` (inspected read-only during this work), with
  the earlier architectural review reference `292991c`.
- Its RAEP adapter crate is `norte-code-raep`, which depends on
  `raep-types` (and, through the workspace, `norte`, `axum`, `tokio`,
  `norte-code-agent`, stores and plugin host).

## Current relationship

Norte Code is a RAEP **consumer**: it implements the server side (RAEP host)
and a client (`norte-code-client`). It currently depends only on RAEP's wire
types, and reimplements delivery, replay, attachments and request caching
inside `norte-code-raep`. That duplication is exactly what the generalized
RAEP mechanisms can absorb.

## Duplicated mechanisms, with their source

| Norte Code source | Mechanism | New RAEP public contract |
| --- | --- | --- |
| `norte-code-raep/src/host/request_cache.rs` (+ `stores.rs` `CachedRequest`, `host/turns.rs`) | Request idempotency keyed by principal/session/frame with fingerprint and in-flight claims | `raep_core::{OperationKey, Fingerprint, IdempotencyRegistry, Admission}`, `raep_server::admission::AdmissionPipeline` |
| `norte-code-raep/src/host/emission.rs` | One writer per session sequence, bounded queue, ordered publication | `raep_server::delivery::SessionDelivery`, `raep_core::{Sequencer, SequenceExhausted}` |
| `norte-code-raep/src/host/replay_access.rs` + `norte-code-core/src/replay.rs` | Replay journal port and access | `raep_ports::DurableSessionJournal` |
| `norte-code-raep/src/host/attachment_registry.rs` + `attachments.rs` | Controller leases, reservation before grant | `raep_server::attachments::{AttachmentSet, Reservation}` |
| `norte-code-raep/src/http/seen_frames.rs` | Bounded delivery deduplication | `raep_client::delivery::StreamTracker` |
| `norte-code-raep/src/host/capabilities.rs` | Capability discovery/negotiation | `raep_types::capabilities::{CapabilityRegistry, Capability, Profile}` |
| `norte-code-raep/src/host/frame_extension.rs` | Extension and client identity | `raep_types::descriptors::{OperationDescriptor, is_valid_namespace}` |
| `norte-code-wire/src/wire/history_window.rs` | Bounded item pagination | `raep_types::history::{HistoryPageRequest, HistoryPageOutcome, Cursor}` |
| `norte-code-raep/src/http/websocket.rs`, `http/events.rs` | WebSocket/SSE carriers | `raep_http::{websocket, sse, state}`, `raep_transport::SseDecoder` |
| Plugin widget representation | Semantic presentation | `raep_types::presentation::{View, Component}` |

## Existing RAEP extensions used by Norte Code

Norte Code defines extension frames such as `norte_code.history_window_v2`
with its own cursor encoding, limits and outcomes. The generalized RAEP
history profile keeps the *semantics* (opaque cursor, explicit outcomes,
revision binding) and drops the concrete encoding and limits, which remain
Norte Code's to choose when it migrates.

## New generalized RAEP mechanisms available to it

- Canonical admission with principal-bound idempotency.
- Reservation-based controller takeover.
- Per-consumer acknowledged replay with typed outcomes.
- Fenced durable session journal contract, implemented by the host over its
  chosen storage infrastructure.
- Capability registry with profiles.
- Discoverable operations and semantic presentation.
- Reusable client delivery handling.

## Future replacement candidates

Only after Norte Code's own tests demonstrate equivalent or stronger
behavior:

1. `RequestCache` -> `AdmissionPipeline`.
2. `emission.rs` writer -> `SessionDelivery` (or its journal port for the
   durable half).
3. `attachment_registry.rs` -> `AttachmentSet`.
4. `seen_frames.rs` -> `StreamTracker`.
5. `history_window_v2` -> `history.item_pagination` (a wire compatibility
   change: cursor format is opaque but the outcome tags change).
6. `capabilities.rs` -> `CapabilityRegistry`.

## Required adapters

- `raep_ports::DurableSessionJournal` over Norte Code's existing replay,
  idempotency and ownership facilities. Norte Code remains responsible for
  choosing and operating its storage infrastructure.
- `raep_http::auth::Authenticator` over its existing token validation.
- Runtime capability adapters (`SessionAccess`, `ExecutionControl`,
  `ExecutionObservationPort`, `HistoryAccess`, `Configuration`) over its
  `norte-code-agent` service, exposing only non-secret state.

## Wire compatibility changes

- History window outcome tag names (`state: page/stale_cursor/...`) if it
  adopts the RAEP profile.
- Capability names move from its wire enum to registry strings.
- No change for any other frame: the envelope and standard frames are
  unchanged.

## Configuration changes

Replay capacity, consumer bound, attachment bound and idempotency retention
move from Norte Code constants to `ServerConfig`/adapter configuration.

## Expected ownership after migration

Norte Code keeps: inference, tools, context, plugins, skills, delegation
policy, workspace, presentation choice, application state. RAEP owns:
admission, attachments, delivery/replay, capability negotiation, carrier
plumbing, client delivery handling.

## Regression risks

- Sequence continuity across its existing stores.
- Its per-turn latest-frame idempotency side path, which the canonical
  fingerprint does not cover (it is a runtime policy).
- Replay retention behavior under its existing caps.
- SSE reconnect behavior in `norte-code-client`.

## Suggested migration order

1. Client-side deduplication and SSE decoding (low risk, isolated).
2. Capability registry (read-only shape).
3. Attachment registry (protocol-side, testable in isolation).
4. Request admission (needs its principal model).
5. Journal port and delivery (needs storage adapters).
6. History profile (wire change, last).

## Verification requirements

Each step needs: its existing test suite passing, RAEP conformance scenarios
for the migrated profile, and a recorded comparison of replay/ack behavior
before removal of the old code. Do not claim code can be removed until the
replacement has equivalent or stronger demonstrated behavior.

## Blockers

- Norte Code's plugin modernization is changing internal APIs; RAEP contracts
  here depend only on observable behavior, so integration is not blocked by
  it, but concrete adapter work would wait for stable `norte-code-agent` APIs.
- Its replay stores' cursor semantics must be inspected before a journal
  adapter is designed.
