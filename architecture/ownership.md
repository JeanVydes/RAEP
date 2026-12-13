# Ownership map

The [architecture](../ARCHITECTURE.md) traces a request and an observation.
This map distinguishes the library defining a contract from the component
allowed to change live state.

| Library | Owns | Leaves to others |
| --- | --- | --- |
| `raep-types` | Validated identities, message payloads, state vocabularies and declarations that generate wire metadata | Live connections, execution policy, rendering |
| `raep-core` | Operation keys and digest types, admission, sequencing and bounded replay algorithms | Async dispatch, persistence and network I/O |
| `raep-ports` | Runtime, authorization, observation, artifact and journal contracts | Implementations, storage layout, agent strategy |
| `raep-server` | Composition, agreement enforcement, attachment generations, request fingerprinting, admission, operation registry, dispatch, publication and recovery coordination | Host execution and private history, carrier framing |
| `raep-client` | Portable handshake, request correlation, delivery order, message assembly, confirmed progress and reconnect semantics | Socket I/O, application decisions and durable views |
| `raep-transport` | Portable WebSocket and SSE framing codecs | HTTP routing, TLS, runtime choice, authorization |
| `raep-net` | Native Tokio client I/O, endpoint and credential confinement, deadlines, bounded reply buffering and partial reads | Request semantics, replay policy, automatic effect retries |
| `raep-http` | Axum server binding, authenticated HTTP connection slots, WebSocket lifetime and SSE readers | A second admission, execution or delivery policy |
| `raep-memory` | Volatile implementations for journals, artifacts, authentication and time | Production durability, deployments' trust policy |
| `raep-conformance` | Reference runtime, reusable journal obligations, interoperability and failure fixtures | Serving code and production storage |

## Who may advance state?

- **Connection and attachment.** The binding owns network lifetime.
  The server owns negotiated context and the active grant for each
  attachment generation. The host decides access. A client ID alone
  cannot recover authority.
- **Invocation and execution.** Server admission claims a key and compares
  its fingerprint. The host runtime alone starts work and determines its
  outcome. A projection of lifecycle or activity cannot start or settle work.
- **Publication.** One server publisher orders each stream. The host
  journal serializes durable changes under the current fence. Carrier
  writers report successful emission, never invent positions. Recipients'
  filtered views do not mutate the journal.
- **Application progress.** One portable client owns the reader and
  correlation table for its attachment. The application chooses when its
  view is applied and, if necessary, persisted. The client tracks confirmed
  positions. The server validates ACKs and manages bounded replay, not the
  application's view or the runtime's observation checkpoint.
- **Host behavior.** The host owns provider selection, credentials, policy,
  scheduling, private data, actual effects and their reconciliation. A
  discovered operation or semantic view can describe these only through
  deliberately exposed public contracts.

[Example applications](../example/project/README.md) and
[benchmarks](../benches/README.md) consume the libraries; neither defines a
protocol rule. The [dependency gate](../scripts/check_dependencies.py)
checks production boundaries separately from development dependencies.
