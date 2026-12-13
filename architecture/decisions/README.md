# Architecture decisions

Start with [typed agent interaction](0028-typed-agent-contract.md) and
[atomic durable recovery](0027-integrated-durable-recovery.md). The latter
defines the boundary between the runtime's external effects and the journal.
See the [ownership map](../ownership.md) for crate responsibilities. The
remaining decisions cover specific authority, transport and verification
questions, not additional wire vocabularies.
