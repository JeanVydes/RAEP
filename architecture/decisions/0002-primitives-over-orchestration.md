# ADR-0002 - Primitives over orchestration policy

**Status:** accepted

## Context

The RFC prescribed hierarchy-specific policies (parent wake-up, budget sharing, cancellation cascade) as core. Non-hierarchical runtimes would have to emulate or violate them.

## Decision

Standardize observable operations and capabilities; leave organization models to runtimes and profiles. Relationships and grants are independent primitives.

## Alternatives considered

- Keep the policies as core (rejected: imposes one organization).
- Remove delegation entirely (rejected: it is useful and interoperable).
- Keep hierarchical delegation as an optional profile over general primitives (chosen).

## Consequences

Trees, DAGs, peer networks and independent workers can all be expressed. Profiles carry the policies that only some runtimes want.

## Compatibility impact

Wire: delegation behavior moves from core to the `delegation` profile. Existing frames keep their meaning when the profile is claimed.

## Verification

The RFC's profile classification and the `architecture/profiles.md` table.
