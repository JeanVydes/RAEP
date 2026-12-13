# ADR-0005 - Canonical operation admission

**Status:** accepted

## Context

The same operation can arrive through either binding. A transport-specific
permission check cannot cover in-process calls or extension handlers.

## Decision

Use the same server admission rules for both bindings and for typed and
schema-backed extensions. Check agreement, authority, target and relevant
preconditions. Bound work before dispatch. For effectful invocations, compare
the stable key and fingerprint and reserve before calling the host. A read
must not create an effect receipt. A retained result still requires access.

## Alternatives considered

- Per-carrier validation (rejected: policies drift).
- Middleware-only (rejected: extensions bypass it).

## Consequences

One place changes when a rule changes. Carriers keep only carrier mechanics.

## Compatibility impact

Internal admission decisions must be identical across bindings.

## Verification

Exercise identical and conflicting retries in the [independent exchange](../../raep-conformance/tests/independent_interop.rs)
and revoked permissions in the [availability test](../../raep-conformance/tests/operation_availability.rs).
