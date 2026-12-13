# Integrating an independent host

1. **Decide what is public.** Assign an agent identity, resolve session
   creation and existing-session access, and expose execution admission,
   cancellation, observations and interaction responses. A text-only agent
   need not emit tool or reasoning events. A concurrent host uses separate
   execution identities rather than inventing one turn state per session.
2. **Bind authority.** Supply the authenticator and authorizer explicitly.
   Scope access to principal, resource and action. Authenticate every binding
   and test that a displaced controller cannot act after a successful takeover.
3. **Register extensions.** Bind one exact namespaced contract to its input
   and output types or schemas. Select its invocation mode and idempotency
   according to actual effects. Keep the handler in the host. A lookup can
   return immediately; long work uses an ordinary execution and a validated
   final output. Both use the same authority and admission path.
4. **Choose continuity.** Set retention, delivery and admission limits. For
   cross-process recovery provide an implementation of the durable journal
   contract. Test it using `raep_conformance::storage::run_storage_conformance`.
   Keep runtime effect reconciliation separate from journal fencing. A RAM
   implementation is not proof of persistence.
5. **Compose the server.** Install only functional optional ports, restrict
   them by policy and expose the selected bindings over authenticated TLS.
   The transport must not maintain its own deduplication or sequencing.
6. **Connect a client.** Complete negotiation and discovery. Attach and store
   the resulting stream identity. Submit with a stable invocation identity,
   process observations in order and acknowledge the contiguous prefix.
   After reconnect, reauthorize and attach after that same position. On a
   retention gap, retrieve an authorized current projection before resuming.
7. **Test the boundary.** Repeat with the independent peer, conflicting
   retries, slow readers, interrupted settlement and an unknown extension.
   Exercise each advertised optional mechanism with a consumer that supports
   it and another that does not.

See the [wire reference](frame-index.md) for message semantics. A view or
discovery result never authorizes a subsequent effect.

## Worked examples

Run `cargo run --locked -p raep-conformance --example host` from the
workspace root. The example manually supplies the six core host ports to
`RuntimeBinding::new`, registers a typed text operation and a dynamic
schema-backed list operation, and checks valid and invalid outputs. It uses
volatile state only and opens no listener.

For a prolonged operation see `raep-conformance/src/reference_runtime/operations.rs`.
The host starts ordinary work and ties the final value to the accepted
contract. For a real client on WebSocket run
`cargo test --locked -p raep-conformance --test independent_interop`.
This requires Python 3 and loopback access, not provider credentials.
