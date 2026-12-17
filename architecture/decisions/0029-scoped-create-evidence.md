# ADR-0029 - Host-delivered evidence for scoped creation

## Context

Create acts before any session or attachment exists. Its stable key cannot be
reused safely across admission lifetimes unless the original lifetime is checked
before a receipt lookup. Discovering a mechanism is not obtaining permission.

## Decision

Use the optional `scoped_create` target of Attach. The trusted host explicitly
delivers evidence for one generation of a fixed principal/agent lane; possession
and negotiation do not replace control authorization. Ordinary Create remains
unchanged for unconfigured pairs; a managed pair cannot downgrade to it.

The volatile Rust server compares evidence under the existing bootstrap order.
Its receipt key and fingerprint include a non-authorizing instance/slot/generation
identity, never the credential. Its host must preserve the complete invocation key
and the effect rules of `SessionAccess`. A pin spans host creation, materialization,
receipt settlement, and the final attachment bind, including on replay. Dropping
the original waiter does not issue another Create or cancel the owned worker.

The host-local administrative handle can identify, issue or compare-and-retire
its exact generation; only issuance returns bearer evidence. Successful retirement
releases its settled Create receipts, not sessions, execution records, observations
or grants. Live, ambiguous and abandoned attempts prevent retirement of their own
lane. Saturation rejects fresh work; lookup of a live duplicate does not dispense
a fresh receipt. Old attempts are rejected before receipt lookup. The fixed lane
set retains a retired frontier, not an accumulating table of dead scopes. An
administrative retirement acknowledgment says nothing about an external effect.

## Compatibility and limits

Peers negotiate this target before using it. An old or unconfigured server does
not offer it. The Rust profile is volatile: a new instance cannot authenticate
earlier evidence, and installing a durable journal does not enable a weaker
fallback. The credential encoding is private to the issuer. Submission scopes,
reclaiming a host's rows and durable recovery are separate guarantees.

See the [wire contract](../../rfc.md#4-security-and-authority), the real-carrier
cases in `raep-net/tests/network/scoped_create`, and the concurrent lifecycle
checks in `raep-conformance/tests/runtime_receipts/continuity/retirement.rs`.
