# Protocol

**Authoritative owner:** `raep-types` for the wire contract, `rfc.md` for its
normative meaning.

## Public contract

The protocol is one envelope plus a typed family of standard payloads. The
envelope (`raep-types::Envelope`) is identical over every carrier:

- `version` identifies the wire semantics.
- `id` identifies the sender's frame for correlation and idempotency.
- `seq` is assigned only by the server's sequencing owner.
- `ref` correlates an answer with a request.
- `session_id`, `turn_id`, `job_id` scope the frame.
- `timestamp` is informational; ordering uses `seq`.
- `type` is a closed standard name or an open extension name.
- `payload` is the typed body.
- `ext` is the open extension boundary.

## Three layers

1. **Core interoperability:** envelope, identity, request correlation, error
   model, version negotiation, capability discovery, authentication boundary,
   operation admission, session attachment, controller authority, event
   ordering, replay, cancellation, observable outcomes and extension
   handling.
2. **Standard optional profiles:** turns, streaming content, tool activity,
   jobs, approvals, client tools, structured output, multimodal content,
   realtime input, history retrieval, item pagination, history
   transformations, configuration, artifact transfer, steering,
   relationships, hierarchical delegation, remote presentation, discoverable
   operations, model catalogue, usage, management, portability,
   notifications, scheduling and collaboration.
3. **Runtime-specific extensions:** plugin installation, native ABIs, slash
   commands, skill systems, memory algorithms, task boards, multiagent
   policies, credential management, workspace policy and UI controls beyond
   the standardized semantics.

A capability may be optional and still standardized: optionality is about
whether a runtime implements it, not about whether its meaning is fixed.

## Internal implementation boundaries

- `raep-types` has no networking, storage or runtime dependency.
- `raep-transport` frames bytes; it never interprets operations.
- `raep-http` maps carriers onto shared protocol state.
- The server never inspects a runtime's private state; it calls capability
  contracts.

## Preconditions

A frame is processed only after: it decodes, its version is negotiated, its
session is authorized, its operation is supported, its operation identity is
admitted, and its bounds hold.

## Failure semantics

Malformed frames, unsupported operations, invalid preconditions, unauthorized
operations, exhausted resources, conflicts, backend failures, timeouts,
cancellation, unknown outcomes and protocol violations are distinct wire
outcomes. An unknown extension is not a malformed frame.

## Forward compatibility

An unknown server event type or unknown enumeration value is delivered as
opaque data and never terminates a connection. An unknown client mutation
request receives an explicit unsupported error. Unknown `ext` keys are
preserved or ignored, never executed.

## Verification

`cargo test --workspace`, the frame vectors (`vectors.json`,
`python validate.py`), and the conformance scenarios in `raep-conformance`.
