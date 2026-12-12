# Divergence matrix

Audit of RAEP at `462d687c65903face0507422eddbdce8c58a92ec` against the RFC,
the implementation, and Norte Code as a read-only reference consumer
(inspected at `91c482f`, current `main`).

Classifications: **protocol bug**, **wire inconsistency**, **missing
implementation**, **runtime-specific policy**, **reusable mechanism**,
**standard profile candidate**, **vendor extension**, **obsolete abstraction**,
**security gap**, **performance gap**, **documentation divergence**.

Implementation status: `done` (implemented and tested), `partial`, `deferred`
(documented, not implemented in this pass), `out` (runtime concern).

## Core protocol

| Area | RFC ref | RFC requirement | RAEP wire | Before | Norte Code behavior | Conforms? | Restrictive? | Classification | Owner | Change | Verification |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Sequence allocation | §17.1 | strictly increasing, never reused, no gaps | `seq: u64` | `Sequencer` saturated at `u64::MAX`, repeating it | `checked_add`, error on exhaustion (`norte-code-raep/src/host/emission.rs:170-175`) | yes | no | protocol bug | `raep-core` | `allocate() -> Result`, `from_high_water` | `raep-core/tests/delivery.rs::sequencer_reports_exhaustion_instead_of_repeating` |
| Replay contiguity | §16, §17.1 | gap is a fault | `seq` | `ReplayWindow::append` accepted increasing non-consecutive sequences | journal enforces contiguity | no | no | protocol bug | `raep-core` | `NonContiguous` outcome | `raep-core/tests/delivery.rs::replay_window_rejects_holes_and_duplicates` |
| Replay outcome taxonomy | §16 | truncated vs lost vs unavailable are distinct | `SESSION_ATTACHED.replay` | one truncation error, empty window for everything else | `ReplayWindow` meta distinguishes bounds/truncation (`norte-code-core/src/replay.rs:23-32`) | partial | no | protocol bug | `raep-core` | `ReplayTruncated`, `CursorInFuture`, `NonContiguous` | `raep-core/tests/delivery.rs` |
| ACK retention | §16 | one client's ACK must not destroy another's replay | `ACK.last_seq` | `acknowledge` popped the shared window | per-connection replay journal, no cross-consumer destruction | yes | no | protocol bug | `raep-core` | per-consumer monotonic ack; eviction only when all consumers acked or retention bound | `raep-core/tests/delivery.rs::one_consumer_acknowledgement_does_not_destroy_another_consumers_replay` |
| ACK validation | §16 | future/invalid ack rejected | `last_seq` | accepted any u64 silently | n/a | no | no | security gap | `raep-core` | `CursorInFuture` | same test |
| Idempotency identity | §16 | repeated id returns original outcome, no repeat of side effects | `id` | `IdempotencyCache<FrameId, Vec<Envelope>>` with no principal, resource or fingerprint; outcomes could be replaced | `RequestKey = (principal, session, id)` + sha256 fingerprint + in-flight claim (`norte-code-raep/src/host/request_cache.rs:18-26`, `host/turns.rs:96-185`) | no (old RAEP) | no | security gap + reusable mechanism | `raep-core`, `raep-server` | `OperationKey`, `Fingerprint`, `IdempotencyRegistry` with Reservation | `raep-server/tests/protocol.rs::admission_rejects_conflicting_reuse...`, `raep-core/tests/delivery.rs` |
| Canonical fingerprint scope | §16 | retries must dedupe | n/a | whole-envelope equality (implicit) | whole envelope sha256, includes timestamp | no (too strict) | yes | wire inconsistency | `raep-server` | canonical JSON of version+type+scope+payload; excludes id, timestamp, untrusted ext | `raep-server/tests/protocol.rs::the_fingerprint_ignores_transport_only_fields` |
| Admission path | §4, §24 | every frame authorized on the session | n/a | each HTTP route and the WS loop validated independently | one turn handler checks ownership before cache (`host/turns.rs:125-185`) | partial | no | security gap | `raep-server`, `raep-http` | one `AdmissionPipeline` | `architecture/admission.md` |
| Global lock | §17.1 | independent progress per session | n/a | one `Arc<Mutex<ProtocolServer>>` around every request | per-session writer task, no global dispatcher lock (`host/emission.rs:46-57,120-135`) | no | no | performance gap | `raep-http` | per-session locks (`SessionLocks`), short critical sections, poison recovery | `raep-http/tests/security.rs::sessions_do_not_share_a_lock` |
| Connection-scoped state | §10, §16, §17 | attachments, delivery, idempotency have distinct lifetimes | n/a | one `ProtocolServer` struct held all of them for one connection | separate registry, journal, request cache (`host/stores.rs`) | no | no | obsolete abstraction | `raep-server` | `attachments`, `delivery`, `admission` modules | `architecture/ownership.md` |
| Controller takeover | §10 | second controller fails unless takeover; previous controller never invalidated before replacement commits | `takeover` | immediate `attached.insert`; no controller concept | reserve-then-grant (`host/attachment_registry.rs:23-68`) | no | no | security gap + reusable mechanism | `raep-server` | `reserve_controller` / `grant` / `cancel` | `raep-server/tests/protocol.rs` takeover tests |
| Panic-prone serialization | general | no panics in production | n/a | `.expect("wire payload serialization cannot fail")`, `.expect("validated capacity")` | n/a | no | no | protocol bug | `raep-server`, `raep-http` | typed errors; poison recovery | clippy `unwrap_used`/`expect_used` deny |
| Reference execution in protocol path | §12 | runtime owns execution | n/a | `ExecutionCoordinator<ModelProvider, ToolExecutorPort>` in `raep-application` accumulating unbounded vectors | inference is the runtime's (`norte-code-agent`) | yes | no | obsolete abstraction | `raep-application`, `raep-ports` | removed; capability ports instead | `raep-ports/tests/contracts.rs` |

## Identity, capabilities and extensions

| Area | RFC ref | Requirement | Before | Norte Code | Classification | Owner | Change | Verification |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Identity domains | §5, §24 | ids never grant authority | one `EntityId` used for session, turn, job, tool call; no principal/attachment/operation types | principal in request key; attachment id | missing implementation | `raep-types`, `raep-http` | distinct wire ids; `Identity`/`Principal`; `OperationKey` | `architecture/identity.md` |
| Capability vs authorization | §6.1, §24 | capability is not a grant | no negotiation or authorization separation | negotiated capabilities are separate from host auth | missing implementation | `raep-types`, `raep-http` | `CapabilityRegistry`, `Authorizer` | `raep-types/tests/profiles.rs` |
| Extension identity | §26.2 | `X_<NS>_` prefix, namespace registry | free `FrameType::Extension(String)`, no validation | custom extension frames with client identity (`host/frame_extension.rs`) | missing implementation | `raep-types` | `is_valid_namespace`, `OperationDescriptor` | `raep-types/tests/profiles.rs` |
| Unknown operation vs malformed frame | §26.2 | distinct | both became `InvalidFrame` | `HostError::InvalidFrame` vs unknown type | wire inconsistency | `raep-server` | `ServerError::UnsupportedOperation` | `raep-http/tests/security.rs::malformed_frames_are_not_operations` |
| Capability registry authority | §6.1 | one registry | RFC table only, Rust strings independent | `norte-code-wire::ServerCapability` enum | documentation divergence | `rfc.md` + `raep-types` | registry cross-check in `scripts/registry_check.py` | verify script |

## Delivery, replay, recovery

| Area | RFC ref | Requirement | Before | Classification | Owner | Change |
| --- | --- | --- | --- | --- | --- | --- |
| Durable journal contract | §17.1 | durable log, reserved blocks, fencing | no port | missing implementation | `raep-ports` | one `DurableSessionJournal` with atomic admission, replay, outcome, reconciliation and ownership semantics |
| Durability claim | §17 | durable before delivery | in-memory only, presented generically | documentation divergence | `architecture/persistence.md` | explicit memory vs durable guarantees |
| Recovery outcomes | §17.3 | lost/gap/corrupt/missing distinct | only truncation | missing implementation | `architecture/recovery.md` | documented taxonomy |
| Client replay handling | §16, §52 | no silent discontinuity | no client crate | missing implementation | `raep-client` | `StreamTracker`, `Correlation` |

## Transports and client

| Area | RFC ref | Requirement | Before | Classification | Owner | Change | Verification |
| --- | --- | --- | --- | --- | --- | --- | --- |
| SSE incremental decoding | §4.5 | chunk boundaries, CRLF, multiple data lines | line-based, trimmed data, one record per call | protocol bug | `raep-transport` | `SseDecoder` incremental bounded | `raep-transport/tests/codecs.rs` |
| SSE data fidelity | §4.5 | whole envelope on data lines | `.trim()` corrupted JSON strings with leading spaces | protocol bug | `raep-transport` | strip only one leading space | same |
| Carrier parity | §4 | WS and SSE same semantics | separate logic per carrier | performance gap | `raep-http` | shared state and admission | `architecture/transport.md` |
| Reusable client | §51 | stateless does not mean no cache | no client crate | missing implementation | `raep-client` | handshake, correlation, delivery | `raep-client/tests/client.rs` |

## Standard profile candidates (RFC already defines them; implementation absent)

| Area | RFC ref | Before | Classification | Change |
| --- | --- | --- | --- | --- |
| Item-pagination history profile | §16, §18 | turn-only `HISTORY_GET` | standard profile candidate | `raep-types::history` with typed continuation outcomes |
| Semantic presentation | none in RFC | absent | standard profile candidate | `raep-types::presentation` |
| Discoverable operations | §26.2 (extensions only) | free-form extension payloads | standard profile candidate | `raep-types::descriptors` |
| Steering | §12.1 (`queue_policy: steer`) | accepted but no milestone vocabulary | standard profile candidate | `raep-types::steering` |
| Usage observation | §28.1 | provider-shaped `Usage` | standard profile candidate | `raep-types::usage` |
| Execution lifecycle/activity | §12.2 | one flat turn state | protocol bug | `raep-types::execution` |
| Capability registry | §6.1 | strings | missing implementation | `raeps-types::capabilities` |

## Runtime-specific policy (must stay out of RAEP)

| Area | Where it belongs | Evidence |
| --- | --- | --- |
| Agent loop, inference construction, provider routing | runtime | Norte Code `norte-code-agent` |
| Context assembly, memory, compaction algorithm | runtime | Norte Code `norte-code-core` context |
| Tool execution, sandboxing | runtime | Norte Code tools |
| Plugin loading, native ABI, skills | runtime | Norte Code plugin host |
| Task board, multiagent policy | runtime | Norte Code delegation |
| Workspace policy | runtime | Norte Code workspace |

## Vendor extensions observed in Norte Code (not proposed for core)

| Behavior | Namespace | Why runtime-specific |
| --- | --- | --- |
| `norte_code.history_window_v2` | Norte Code | Its cursor encoding and limits are its own; the general shape became the `history.item_pagination` profile (`norte-code-wire/src/wire/history_window.rs`) |
| Plugin widget components | Norte Code | Presentation vocabulary beyond the standardized small set |
| `child_turn_policy`, budget sharing | Norte Code delegation policy | Profile policy, not core |

## Known remaining gaps (deferred)

| Gap | Why deferred |
| --- | --- |
| Full RFC rewrite of every section to the profile split | The normative text is 276 KB; the registry and core sections were updated in this pass, remaining sections are tracked in `docs/implementation/roadmap.md` |
| Host durable journal implementation | RAEP defines a backend-neutral `DurableSessionJournal`; each host implements it with its own infrastructure and runs the reusable storage conformance suite. RAEP intentionally ships no production storage backend. |
| Full HTTP resource catalogue from §4.7 | Out of this pass; tracked in the roadmap |
| Independent non-Rust client | Required for stable conformance; not created (see `nortecode-integration.md` and `progress.md`) |
| Norte Code integration | Explicitly out of scope and read-only |
