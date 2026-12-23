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

See the [RFC](https://github.com/JeanVydes/RAEP/blob/main/rfc.md) for behavior and the
[wire reference](frame-index.md) for vocabulary. A view or
discovery result never authorizes a subsequent effect.

Protocol types are generic over `raep_types::Domain`. A deployment implements
that trait with its own agents, resources, session targets, messages, tools,
reasoning, usage, activities, interactions and presentation vocabulary, then
composes `ProtocolServer<YourDomain>` and `Client<YourDomain, Carrier>`. The
repository's `raep_reference::ReferenceDomain` is a complete example; RAEP
contains no default domain vocabulary. `schemas.json` and `vectors.json` are
generated from `ReferenceDomain`; generate your deployment's schema from
`raep_types::Frame<YourDomain>`. A client may use `raep_client::types` for the
public wire surface instead of depending directly on `raep-types`.

## A private host with two operations

Run `cargo run --locked -p raep-conformance --example host` from the
workspace root. In [host.rs](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/examples/host.rs), one
in-memory agent supplies six independent ports. The host registers a typed
text operation and a dynamic schema-backed list operation. It rejects an
invalid output before starting the server.

The example integrates a **trusted local caller**, not a network listener.
The host generates a principal privately. `LocalPolicy` restricts discovery
to the server and two exact contracts, session creation to one agent and
calls to the newly created session. The caller negotiates Core, checks the
discovery correlation, attaches, invokes both contracts and releases its
connection. Neither a client identifier nor a contract name proves identity.

To adapt that composition:

1. Install the optional ports on the binding *before* constructing the server.
   For example, `binding.with_presentation(provider)` adds a presentation
   source. `ServerConfig::allowed_capabilities` can restrict installed support,
   not grant access. Set connection, admission and replay bounds explicitly
   for the workload.
2. Construct `ProtocolServer::with_runtime(config, binding)?`. To survive a
   process exit, install `server.with_durable_journal(journal)` with an
   `Arc<dyn DurableSessionJournal>` backed by the application's storage.
   Verify it against the same [journal suite](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/tests/storage_conformance.rs)
   and separately test recovery of actual host effects.
3. For network access pass the server to
   `raep_http::shared_state(server, authorizer, authenticator, batch_limit)`
   and serve `raep_http::router(state)` behind authenticated TLS. Derive
   the principal from a verified credential and supply the current time.
   Do not copy the local identity shortcut or test credentials into a listener.

## Releasing an HTTP connection

Authenticate each request. A connection ID is not a secret credential.
Send an authenticated DELETE to `/raep/v2/connection` on shutdown. Closing
an SSE response stops that reader, not the logical HTTP connection. Losing
the client before DELETE must not consume capacity indefinitely.

In `raep-http`, an unused HTTP negotiation expires 30 seconds after issue
or at the original credential expiry, whichever comes first. Present the
ID with the same authenticated principal before then. The next valid
negotiation reclaims expired slots before checking capacity; there is no
background timer. This is an implementation policy, **not a protocol
timeout** or a lease on active sessions. After first use, provide finite
credential lifetimes or a host release policy for abandoned connections.
WebSocket lifetime follows the socket instead.

## Executable integration paths

Use `cargo test --locked -p raep-conformance --test NAME`, substituting
the target below. Loopback tests need Python 3 and local sockets, not a
provider account.

- `independent_interop`: follow the [independent Python caller](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/tests/independent_agent.py)
  from discovery and session creation through concurrent executions, tool
  observations, approval, output, cancellation and reconnect. Its
  [WebSocket peer](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/tests/independent_websocket.py) shows
  framing, correlation, ACK and reattachment to an existing session. Compare
  [the Rust client](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/tests/independent_interop.rs).
- The same target invokes an immediate conversion and a prolonged character
  count. Compare the [host registration](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/src/reference_runtime/operations.rs)
  with the caller's `extensions` function. The latter waits for both the
  matching operation output and terminal outcome before retrying the same
  invocation and checking a conflicting reuse.
- `scenarios`: [controller and observer clients](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/tests/scenarios.rs)
  demonstrate a failed takeover on a replay gap and a client-tool challenge.
  Answer the challenge with the matching call identity, never an observation.
- `durable_process_restart`: [separate processes](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/tests/durable_process_restart.rs)
  reopen [external test storage](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/tests/support/persistence.rs)
  and reconcile a host effect across an interruption. This fixture is not
  a production database.
- `presentation`: [a semantic view](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/tests/presentation.rs)
  points at a registered operation. Authorization of the action remains a
  separate check from viewing it.

## Processing incremental output

Keep one `raep_reference::MessageAssembler` per authorized session stream.
Construct it with the attachment, the sequence from your last applied cursor
(or `None` at origin), a limit on retained message IDs and a byte budget.
The returned high-water mark is not an applied cursor. See
`through_settlement` in the [client scenarios](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/tests/scenarios.rs).

Pass the `Processed` value for each new `Delivery::Deliver` to `apply` in
order, including non-message observations and withheld positions.
A message close yields an `Observed<Message>` with typed parts;
an execution outcome is not a substitute for close. Apply the result before
`confirm_processed`, then use `acknowledge_confirmed` for the cumulative ACK.
The client suppresses duplicates and the assembler checks the next position,
part index, execution and UTF-8 byte offset. On an error do not confirm the
frame. Recover missing positions before continuing. Preserve partial messages
across a reconnect at the same applied cursor, or rebuild from a trusted
boundary; a suffix starting midway through a message is not enough.

`confirm_processed` advances the local cursor only. If a restart must
recover the application's state, persist that state and cursor together
before confirming. `acknowledge_confirmed` sends the newly confirmed
prefix; it does not wait for a positive protocol response. Neither call
settles an invocation. Replay is bounded even without ACKs, and an ACK
can let the server release positions. Resume from the recoverable applied
position, never the latest read, last attempted send or stream high-water
mark. A gap may require a host-specific snapshot; RAEP does not provide
an automatic reconstruction of the application's view.

For WebSocket, inspect `Client::delivery_interrupted()` after receiving an
unsolicited interruption. `Delivery::Interrupted` stops the active reader;
`Delivery::ReplayExpired` additionally requires gap recovery. Inspect the
original control for the typed cause. Neither outcome completes an unrelated
request or proves that pending work was cancelled. Reattach or reconnect
rather than replaying on the stopped reader.
