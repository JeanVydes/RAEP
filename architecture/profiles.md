# Profiles

**Authoritative owner:** `raep-types::capabilities` (declarations) and the
module owning each profile's types.

A profile is an optional, standardized bundle of behavior: optional to
implement, fixed in meaning once claimed. Optionality is about the runtime,
not about the semantics.

## Classification

| Class | Capabilities | Owner |
| --- | --- | --- |
| Fundamental infrastructure | envelope, identity, correlation, error model, version negotiation, capability discovery, auth boundary, admission, attach, controller authority, ordering, replay, cancellation, outcomes, extensions | `raep-types`, `raep-core`, `raep-server` |
| Standard optional profiles | turns, streaming, tools, jobs, approvals, client tools, structured output, multimodal, realtime input, history retrieval, item pagination, history transformations, configuration, artifacts, steering, relationships, hierarchical delegation, remote presentation, discoverable operations, model catalogue, usage, management, portability, notifications, scheduling, collaboration, federation | profile modules in `raep-types`, adapters in `raep-ports` |
| Runtime-specific extensions | plugin install, native ABI, slash commands, skills, memory algorithms, task boards, multiagent policies, credentials, workspace policy, extra UI controls | `X_<NS>_` extensions |

## Rules

- A profile declares its required capabilities (`Profile::requires`) and its
  dependencies on other profiles.
- A server advertises a profile only when it passes that profile's
  executable scenarios (`raep-conformance`). Types existing is not enough.
- A profile never changes core semantics; it adds operations and events.
- A runtime that implements no optional profile is still a conforming core
  server.
- Hierarchical delegation is a profile, not a universal model: trees, DAGs,
  peer networks, independent workers and custom orchestration all compose from
  the same primitives (relationships, scoped grants, execution creation,
  observation, messaging, cancellation and optional provenance).

## Named profiles in this implementation

| Profile | Types | Runtime contract | Executable carrier path |
| --- | --- | --- | --- |
| `history.item_pagination` | `raep-types::history` | `HistoryAccess` | Authenticated bounded history resource |
| `presentation` | `raep-types::presentation` | `PresentationAccess` | Authenticated revisioned presentation resource |
| `steering` | `raep-types::steering` | `ExecutionControl::steer` with stable key and fingerprint | `USER_INPUT.queue_policy=steer`, atomic result/event settlement |
| `execution` | `raep-types::execution` | `ExecutionControl`, `ExecutionObservationPort` | Admission, observation, cancellation and reconciliation |
| `usage` | `raep-types::usage` | `ExecutionObservation::Usage` | Sequenced execution observation |
| `operations` | `raep-types::descriptors` | `RuntimeOperationAccess` and bounded `OperationCatalog` | Public discovery and authorized idempotent immediate invocation |

## Verification

`ProtocolServer` strips the five port-derived capability names from static
configuration, then derives them from installed runtime capabilities. The
`operations` claim appears only after an invocation port is installed and at
least one valid operation is registered. Other profile capabilities may only
be advertised by a host after its own executable scenario passes. The registry
gate treats conditional capabilities separately from unconditional claims and
unsupported profiles.
