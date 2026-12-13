# ADR-0028: typed agent interaction, open host behavior

**Context.** Generic RPC loses message, tool, interaction and execution
semantics. Standardizing each host feature instead requires clients to model
the internals of unrelated agents. Even an optional profile imposes meanings
and version obligations on all implementations that support it.

**Decision.** Standardize mechanisms needed for shared interaction. Leave
strategies and private state to the host, accessible only through explicitly
exposed operations, resources, events and interactions. Preserve typed identity
domains, including separate contract, invocation and execution identities.
Authenticate a structured principal; authorize an action independently of
capability agreement. Reserve the caller's invocation under that principal and
resource, comparing a stable semantic fingerprint. Keep unresolved effects
indeterminate rather than claiming exactly-once execution.

**Alternatives.** Neither an extensible string for each discriminator nor
parallel registries in the RFC, validator and dispatcher can guarantee payload
agreement. The public wire enum owns its payload. Its declarations produce the
schema and reference. The RFC owns semantics that cannot be derived.

**Consequences.** Incompatible envelope baseline, no legacy dispatch path.
A known observation does not need a negotiation flag. A negotiated mechanism
requires complete behavior. Configuration cannot create missing support.
Replaying the public stream is not access to the host's private history.

**Verification.** Compare the generated schema and index with the actual
wire types. Exercise independent negative and positive vectors, invocation
conflicts, stale authority, reconnect and a host-defined operation unknown to
the protocol. Verify volatile and cross-process journal guarantees separately.
