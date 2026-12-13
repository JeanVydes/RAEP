# Changing operation availability on a running host

A contract describes what a caller can send and receive. A deployment decides
where that contract is usable today. Keep the first stable and let the host own
the second. A client should address the **exact name and version** returned by
discovery, not pick a version by sorting strings.

## What is fixed?

Before constructing a `RuntimeBinding`, install one handler per exact
`OperationContractId` in the `OperationRegistry`:

- `register` derives schemas from the handler's Rust input and output types.
- `register_dynamic` accepts a host adapter with explicit JSON Schemas and
  JSON values. The registry validates the schemas at installation and checks
  the values at dispatch. *Dynamic* describes the schema boundary, not a
  mutation API on a running server.

Versions can coexist. A duplicate identity is rejected. Do not replace a
schema or change the meaning, scope, side effects or idempotency of an
existing version. Register another exact version instead. An optional
`offer_extension` advertises a mechanism, not access to every implementation
or version. A connection's negotiation does not expand when a host enables
another deployment.

## What can change without restarting?

Use a host-owned handler for each known contract. Its current provider may
depend on the authenticated principal, tenant and addressed agent or session.

1. **Install or retire** the provider in host state. Do not mutate wire
   contracts or create another protocol dispatcher.
2. **Refresh discovery** with a new `Discover` request. The server consults
   agent discovery and filters descriptors by negotiated requirements and
   each exact contract's `Discover` grant on `ResourceRef::Server`. Withdraw
   this grant when a principal should no longer see a contract. There is no
   automatic catalog push. Independent checks do not promise an atomic global
   snapshot across concurrent changes.
3. **Check the target separately.** The standard catalog lists supported
   resource *kinds*, not enabled instances. If callers need an explicit
   per-resource list, an application may expose an ordinary typed, read-only
   operation returning visible contract IDs for that target. Intersect these
   IDs with the current catalog. The example uses `demo.available`; neither
   that name nor the operation is required by RAEP. Restrict the answer to
   what the caller may see. A listing never grants invocation rights.
4. **Invoke through the ordinary server path.** The authorizer checks the
   current scope, principal, exact operation and actual resource. The server
   also checks the attachment and resource binding. Before starting work,
   recheck availability and pin a provider in one host decision. If withdrawal
   won, reject without side effects. Otherwise finish on the pinned generation;
   never hold a mutable host lock across an await.

A valid retained retry still goes through authorization. If permission has
been revoked it is not a way to read a private result. If still authorized,
a recorded response is replayed rather than recomputed on a new provider.
For long work the host must preserve its execution identity and provider
association across recovery. Keep the original contract and output validator
available while a started execution can still publish results. Account for
pending reconciliation, retained output and replay authorization before
retiring the old composition.

## When a new composition is necessary

An entirely new contract not previously installed cannot appear in an
existing binding. Construct and validate a new binding, route new clients to
it with fresh negotiation, and drain existing sessions on their owning
composition. Preserve journal fencing and stable-key reconciliation; never
run two independent owners for one stream or silently redirect an active
invocation to a different version. RAEP supplies neither a plugin loader nor
a live migration coordinator.

## Executable example

Run `cargo test --locked -p raep-conformance --test operation_availability`.
The [test host](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/tests/operation_availability.rs) uses one
authenticated account and the real server dispatcher. It changes grants and
providers on one connection, checks agent versus session visibility and
withdrawal before invocation, then pauses an active call during replacement.
The original call and its replay return the old value; only a fresh invocation
uses the replacement. This is an in-process composition test, not evidence
of production persistence or cross-server migration.
