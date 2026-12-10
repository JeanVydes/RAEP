# RAEP architecture

**Status:** implementation architecture for this repository.
**Normative companion:** [`rfc.md`](rfc.md) defines interoperable wire
behavior; this document and [`architecture/`](architecture/) define how the
reference implementation is organized. When they disagree about the wire, the
RFC wins. When they disagree about ownership, this document wins.

## Purpose

RAEP provides interoperable remote interaction with agentic runtimes, and
reusable infrastructure for implementing that interaction: typed protocol
representations, delivery, admission, authorization, replay, transports,
server and client composition, extension discovery and executable
conformance.

It is not an agent harness. It does not own inference, tool execution,
context assembly, orchestration policy or presentation rendering.

## Fundamental ownership

| Concept | Authoritative owner |
| --- | --- |
| Execution and application state | The concrete runtime, behind `raep-ports` capability contracts |
| Protocol semantics, observation, admission, delivery, connection authority | RAEP (`raep-types`, `raep-core`, `raep-server`) |
| Physical storage representation | The storage adapter implementing a RAEP port |
| Carrier mechanics (HTTP, WebSocket, SSE) | `raep-http`, `raep-transport` |
| Local projections, caches, cursors | The client (`raep-client`) |

A runtime adapter never hands its whole service object to RAEP, and RAEP never
becomes a second mutable copy of runtime state.

## Runtime boundary

`raep-ports` defines small, independent capability contracts
(`SessionAccess`, `ExecutionControl`, `ExecutionObservationPort`,
`HistoryAccess`, `Configuration`, `ArtifactAccess`, `JobControl`, ...). A
runtime implements only what it has. There is no universal `AgentRuntime`
trait and no mandatory model/tool loop: the removed `ExecutionCoordinator`
was inference orchestration, not protocol infrastructure.

## Delivery boundary

Event delivery is owned independently from runtime execution:
`raep-server::delivery::SessionDelivery` owns one session's sequence, retention
and per-consumer acknowledgement. Sequence allocation is fallible; a value is
never reused after exhaustion. Replay distinguishes truncation, future
cursors, holes and stream replacement.

## Authorization boundary

Authenticated identity, capability negotiation, resource visibility and
permission to execute are four independent facts. A capability is not a grant,
a resource id is not a grant, and a relationship is not a grant. The admission
pipeline (`raep-server::admission`) is the single place where a request becomes
an operation.

## Extension boundary

Extensions contribute discoverable operations and observational semantics
through namespaced identifiers. They cannot bypass authentication,
authorization, idempotency, admission, sequencing, resource limits or
lifecycle guarantees.

## Crate map

```text
raep-types      wire contract: envelopes, ids, standard payloads, profiles, descriptors
raep-domain     portable domain invariants (session/turn/job aggregates)
raep-ports      substitution contracts: runtime capabilities, storage, auth, clock
raep-core       portable delivery primitives: sequencing, replay, admission identity
raep-application reusable protocol use cases over the domain
raep-memory     deterministic in-memory adapters
raep-transport  carrier codecs (WebSocket text, SSE framing)
raep-server     protocol composition: admission, attachments, delivery
raep-http       Axum carriers: WebSocket, SSE, HTTP commands, auth
raep-client     reusable client: correlation, ordering, dedup, recovery
raep-conformance executable black-box verification and the reference runtime
```

The dependency graph is checked mechanically
(`scripts/check_dependencies.py`): wire types depend on no runtime, core on no
application, the reference runtime is isolated, and nothing depends on Norte
Code or Norte.

## Independence

RAEP does not depend on Norte Code, Norte, Faceta, TerminalUI or any
inference SDK. Norte Code is a reference consumer studied read-only; see
[`docs/implementation/nortecode-integration.md`](docs/implementation/nortecode-integration.md).

## Conformance

Protocol behavior is verified through public black-box scenarios
(`raep-conformance`), and conformance reports distinguish supported-and-passed,
supported-and-failed, unsupported, skipped-with-reason and not-executed.

## Performance

Performance is measured at real execution boundaries with reproducible
benchmarks; claims require recorded evidence. See
[`architecture/performance.md`](architecture/performance.md).
