# Extensions

**Authoritative owner:** `raep-types::descriptors` (namespaces and operation
metadata), `rfc.md` §26.2 (naming rules).

## Namespaces

An extension namespace is `[a-z0-9][a-z0-9._-]*`, owned by its registrant
(`is_valid_namespace`). Names use it consistently:

- frame type: `X_<NS>_<NAME>`
- capability: `X_<NS>_<capability>`
- error code: `X_<NS>_<CODE>`
- operation id: `<ns>.<operation>`

## Operation descriptors

An extension operation is a `OperationDescriptor` with `namespace` set. It
declares version, schemas, applicable resources, required capabilities,
side-effect class, invocation mode, cancellation and progress support, and
idempotency. The schema must use only local `$ref` and stay under the
negotiated size.

A descriptor is metadata, not authority: invocation passes through the same
admission, authorization and idempotency path as a standard frame. An
extension never needs a patch to RAEP's core registry to define a new
operation.

## Rules

- An extension cannot override a core invariant, and cannot bypass
  authentication, authorization, idempotency, admission, sequencing, resource
  limits or lifecycle guarantees.
- Unknown *observational* extension data is preserved opaquely or ignored.
  Unknown *mutation* requests receive an explicit unsupported outcome
  (`UNKNOWN_TYPE`), never a silent success.
- An unknown operation is not a malformed frame: `INVALID_FRAME` is reserved
  for frames that do not decode.
- Extension payloads are bounded: the frame limit applies, plus any descriptor
  limit.
- Extension data is namespaced inside `ext`; it never sits at the envelope's
  top level.

## Compatibility

An extension version is part of its identity. A receiver that does not know a
version treats it as unknown, not as an older one.

## Verification

`raep-types/tests/profiles.rs` (namespace and descriptor validation),
`raep-conformance/tests/scenarios.rs` (an extension operation admitted through
the ordinary pipeline).
