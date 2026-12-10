# Ownership

## Authoritative owners

| Concept | Owner | Not the owner |
| --- | --- | --- |
| Wire envelope and payload shapes | `raep-types` | `raep-http`, `raep-client` |
| Validated wire identifiers | `raep-types::ids` | domain aggregates |
| Domain session/turn/job invariants | `raep-domain` | `raep-server` |
| Sequence allocation | `raep-core::Sequencer` | server handlers |
| Replay retention and consumer progress | `raep-core::ReplayWindow` | acknowledgement handlers |
| Operation identity and admission records | `raep-core::IdempotencyRegistry` | HTTP routes |
| Request fingerprint scope | `raep-server::idempotency` | extensions |
| Attachment/controller authority | `raep-server::attachments` | runtime adapters |
| Session stream composition | `raep-server::delivery` | `raep-http` |
| Carrier mechanics | `raep-http`, `raep-transport` | protocol core |
| Runtime execution state | The concrete runtime | RAEP |
| Client projection and cursors | `raep-client` | server |

## Mutation authorities

One authority per mutable resource:

- **Session aggregate:** the runtime, through `SessionAccess` /
  `ExecutionControl`. RAEP keeps only protocol-side attachment and delivery
  state keyed by the session.
- **Session event sequence:** exactly one `SessionDelivery` per session.
  There is never a second writer for the same stream.
- **Controller attachment:** `AttachmentSet`, through a reservation that
  must be granted; nothing else writes controller state.
- **Operation outcome:** the reservation owner. A settled outcome is never
  replaced.
- **Consumer acknowledgement:** the consumer itself, monotonically.

## Projections

A projection may differ from its owner for serialization, privacy,
compatibility or transport. Examples: the wire `TurnState` from the domain
`TurnState` (`raep-application::mapping`), the HTTP error body from a
`ServerError`, the client's `StreamTracker` state from the server's stream.
A projection is never written back as authority.

## Lifecycle owners

| Lifecycle | Owner |
| --- | --- |
| Execution lifecycle | `raep-types::ExecutionLifecycle`, transitioned only by the runtime |
| Activity set | `raep-types::ActivitySet`, runtime-reported |
| Attachment | `raep-server::attachments` |
| Operation admission | `raep-server::admission` |
| Replay stream | `raep-server::delivery` |
| Client stream generation | `raep-client::delivery` |
| Session domain status | `raep-domain::Session` |

## Enforcement

`scripts/check_dependencies.py` reads `cargo metadata` and fails when a crate
depends on a forbidden one. Ownership that can be checked by a compiler or a
script is checked there; the rest is enforced by review against this document.
