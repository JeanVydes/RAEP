# Ownership

| Owner | Owns | Must not own |
|---|---|---|
| raep-types | Validated identities, interoperable messages, closed vocabularies and derivable metadata | Agent policy, transport I/O |
| raep-core | Pure admission, ordering, replay and protocol algorithms | A runtime or storage engine |
| raep-ports | Effect boundaries for runtime, authority and journal implementations | Agent strategy and persistence schema |
| raep-server | Composition, admission, dispatch, attachment authority, settlement and publication | A second agent session model |
| raep-client | Peer agreement, correlation, assembly, deduplication and continuity | Rendering or host policy |
| raep-transport | Portable binding codecs | Protocol admission or authorization |
| raep-http | WebSocket and HTTP/SSE binding to the same protocol path | A per-carrier semantic dispatcher |
| raep-memory | Volatile reference storage | Durable guarantees |
| raep-conformance | Reusable obligations and independent test peers | Production server dependencies |
| Host | Private state, execution, authorization decisions, durable backend and external effects | A parallel copy of RAEP delivery |

A projection carries only what must cross its boundary. Attachment authority
belongs to the server, execution truth to the runtime, stream sequencing to
one publisher and receipt progress to the consumer. An observation changes
none of those ownership assignments.
