# Profiles

**Authoritative owner:** `raep-types::capabilities` (declarations) and the
module owning each profile's types.

A profile is an optional, standardized bundle of behavior: optional to
implement, fixed in meaning once claimed. Optionality is about the runtime,
not about the semantics.

## Classification

The RFC's **Core** conformance level is the mandatory protocol baseline.
**Tools**, **Jobs**, and **Resilient** are additional conformance levels; the
other named features are optional profiles. They are not obligations of every
Core implementation. A host may omit an optional feature, and RAEP must then
omit its capability from `HELLO` and reject its operations as unsupported.
Installing a port alone does not claim a profile unless the port covers all
operations and event behavior that profile requires.

| Class | Capabilities | Owner |
| --- | --- | --- |
| Core protocol | envelope, identity and refresh, correlation, error model, version negotiation, capability discovery, auth boundary, admission, attach, controller authority, turn lifecycle, prompt input, cancellation, outcomes, extensions | `raep-types`, `raep-core`, `raep-server`, carrier adapters |
| Standard optional profiles | streaming/tool details, jobs, approvals, client tools, structured output, multimodal, realtime input, history retrieval and transformations, item pagination, reconfiguration, artifacts, steering, relationships, hierarchical delegation, remote presentation, discoverable operations, model catalogue, usage, management, portability, notifications, scheduling, collaboration, federation | profile modules in `raep-types`, adapters in `raep-ports` |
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
| `jobs` | `raep-types::tools` | Host-owned `JobControl` plus host lifecycle publication | Bounded `JOB_GET`, `JOB_LIST`, and idempotent `CANCEL_JOB` with correlated `JOB_FINISHED` |

## Verification

`ProtocolServer` strips the port-derived capability names from static
configuration, then derives them from installed runtime capabilities. The
`operations` claim appears only after an invocation port is installed and at
least one valid operation is registered. Other profile capabilities may only
be advertised by a host after its own executable scenario passes. The registry
gate treats conditional capabilities separately from unconditional claims and
unsupported profiles.

The RFC's standard frame catalogue is larger than Core. Recognized optional
commands remain in the wire registry even when this server omits their
profiles. The dispatcher maps each such request to `CAPABILITY_REQUIRED`; the
server does not advertise a capability for a handler that is incomplete.
`scripts/registry_check.py` checks this operation-to-capability map against the
RFC capability registry. The audit classifies RFC error codes that are absent
from this host implementation as belonging to omitted optional profiles; an
unclassified missing code fails the gate.

The `jobs` claim is explicit through `RuntimeCapabilities::with_jobs_support()`;
installing a `JobControl` port alone does not advertise or enable the Jobs
level. That host declaration covers the complete RFC §14 behavior, including
job creation/lifecycle events, isolation, limits, retention, cancellation and
session-close behavior. RAEP forwards queries and stable-key cancellation but
does not schedule jobs or manage host processes.

The Core baseline follows RFC §30: Sections 4.1–4.4, 4.6, 5, 6, 10,
12.1–12.3, prompt input in 12.4, 15, 23, and §24 items 1–4. Jobs and detached
job scheduling belong to the optional Jobs level (Tools plus §14); absence of
the `jobs` capability is valid when it is not advertised. `HELLO` advertises
capabilities, not an implied claim that every level or profile is complete.
