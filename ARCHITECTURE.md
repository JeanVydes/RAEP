# RAEP architecture

A client talks to an agent through **public work and observations**. The
host remains the source of truth for what the agent does. RAEP owns how
the peers agree, how work is admitted to the protocol, which attachment
can act, and how a client follows and recovers the public stream. The
[RFC](rfc.md) defines interoperability; this document describes the Rust
implementation. Component names below indicate a data path, not Cargo edges.

```text
Application → raep-client → raep-net ── WebSocket or HTTP/SSE ── raep-http
                                                                  │
                                                          raep-server
                                                           │        │
                                          raep-ports: runtime   journal
                                                           │        │
                                                   host effects   host storage
```

Both network ends use portable `raep-transport` codecs. The client can
instead use a platform-supplied carrier; a trusted in-process host can call
the server without a network adapter. Neither alternative bypasses protocol
validation. `raep-types` defines identities, messages and wire metadata.
`raep-core` supplies deterministic algorithms for admission, sequencing and
replay. The [ownership map](architecture/ownership.md) identifies the
mutation authority at each boundary.

`raep-types` owns the protocol mechanisms and the `Domain` contract, not any
application vocabulary. The selected domain defines agents, resources,
messages, tools, reasoning, usage, activities, interactions and presentation.
`raep-reference` is a consumer/example domain used by the walkthrough,
benchmarks and conformance fixtures; production crates never depend on it.
Presentation is generic through `Domain::Presentation`: RAEP validates the
shell and authorized operation references while the domain validates its own
components.


## Composition and trust

A host binds its discovery, session access, execution control, observation,
interaction and resource implementations through `RuntimeBinding`. It
installs the operation registry and any optional providers before building
`ProtocolServer`. Typed handlers and handlers with explicit JSON Schemas
share the same registry. An operation version identifies one contract;
[provider availability](docs/operation-availability.md) can change without
changing that contract.

Installed support bounds the offer. Configuration may narrow it, then peer
agreement narrows it again. Neither configuration nor negotiation grants
access. The host supplies credential verification and policy. The binding
establishes the principal; the server checks the current action, resource
and attachment against that authority. The runtime also guards its own
state. A discoverable contract, observed challenge or rendered action
cannot stand in for these checks.

## Request and effect path

1. The binding bounds input and decodes a typed frame. The server checks
   the connection's agreement, message context and applicable permissions.
   Read-only queries return scoped projections, not unrestricted host handles.
2. An attachment selects an authorized session and mode. Replacement
   validates continuity before displacing a controller. Failed takeover
   leaves the prior grant intact; stale generations cannot act for the new
   attachment.
3. For invocation-bearing work, reserve the stable key under principal and
   resource before dispatch. A new frame ID identifies a new exchange, not
   necessarily new work. Reusing a key with different content conflicts;
   an exact authorized retry may recover a retained result.
4. The runtime owns execution and external effects. RAEP records the
   outcome of admission and observes execution separately. A cancellation
   request is not settlement. A session may have simultaneous executions;
   each execution may have overlapping activities.

## Publication and recovery path

1. Read host observations from the host's own checkpoint. One sequencing
   authority assigns contiguous positions on the session stream. No socket
   allocates sequence numbers. A durable journal checks its writer fence
   and atomically commits related events, receipts and pending-work changes.
2. For live and replayed events, check current session access and project
   each position for the recipient. Where only the existence of the
   position may be disclosed, `event.withheld` preserves order without
   exposing its contents. Never persist that projection in place of the
   source event.
3. A successful carrier write advances the attachment's emitted ceiling.
   This is not an ACK. The portable client independently correlates
   responses, detects ordering errors and exposes new deliveries to the
   application. The application assembles and applies observations before
   confirming them; only the contiguous confirmed prefix is eligible for
   its cumulative ACK.
4. The server checks the ACK against the emitting attachment and stream.
   The in-memory replay window can release the prefix acknowledged by all
   registered consumers. Capacity still limits replay for slow clients.
   Journal retention and invocation outcome retention are separate policies.
   Neither receipt of an ACK nor its absence proves an external effect.

A host checkpoint, a public stream position, and a client's persisted view
are different records. On connection loss, reauthorize and resume after
the last position the application can actually recover. A retention gap
requires explicit resynchronization. On process loss, only a durable host
journal plus runtime reconciliation can recover work across the gap between
effect and receipt. [ADR-0027](architecture/decisions/0027-integrated-durable-recovery.md)
describes that boundary. The volatile `raep-memory` implementation is a
test and development control.

## Lifetimes and evidence

Use one reader per client. `raep-net` retains partial input when a pending
selectable read loses to local input. A cancelled write is different:
reconnect and resolve the ambiguous outcome rather than blindly sending
again. The host owns network shutdown, finite credentials and abandoned
connection policy. Releasing an HTTP connection or closing a socket is not
a session close or execution cancellation.

- [Host integration](docs/implementation-guide.md) and the
  [walkthrough](example/project/README.md) show the public boundaries in use.
- [Decisions](architecture/decisions/README.md) explain constraints;
  [dependency checks](scripts/check_dependencies.py) enforce the crate graph.
- `raep-conformance` contains the reference runtime and independent-peer
  tests, not serving dependencies. [Journal conformance](docs/implementation/journal-conformance.md)
  checks observable storage behavior, not physical durability. Separate
  [performance measurements](architecture/performance.md) characterize
  specific workloads, not protocol guarantees.
