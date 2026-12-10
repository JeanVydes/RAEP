# Conformance

**Authoritative owner:** `raep-conformance`.

## What conformance means

Conformance is executable, black-box evidence that an implementation exhibits
the protocol's observable behavior through its public carriers. It is not
schema validation, and it is not the existence of a type.

## Two tiers

1. **Structural vectors** (`vectors.json`, `schemas.json`): frames that must
   validate or fail against the envelope and frame schemas. Necessary, not
   sufficient.
2. **Operational scenarios** (`raep_conformance::scenarios`): sequences that
   drive a running fixture through real protocol paths and check outcomes:
   replay ordering and truncation, multi-observer acknowledgement, concurrent
   duplicates, conflicting duplicates, controller takeover, runtime
   observation, history pagination, extension admission and failure
   injection.

## Report vocabulary

Every capability or scenario reports exactly one of:

- `supported_passed`
- `supported_failed`
- `unsupported`
- `skipped { reason }` (only when a required capability is not advertised)
- `not_executed`

An unsupported profile is never reported as passing.

## Independence

A reference server and an application using the same RAEP server library are
different runtime integrations, not independent protocol implementations.
Independent interoperability requires independent implementations (e.g. a
non-Rust client) that actually exist and pass. This repository does not claim
the RFC's stability criterion is met: only the reference implementation
exists here.

## Reference runtime

`raep_conformance::reference_runtime::ReferenceRuntime` is a deterministic
runtime with no model, credential or network. It exercises the public
integration path and is explicitly not a production dependency.

## Verification

`cargo test -p raep-conformance` runs the vectors, the schemas and the
operational scenarios.
