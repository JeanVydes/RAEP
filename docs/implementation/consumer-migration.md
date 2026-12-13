# Replace a harness-owned RAEP client

Use [the wire reference](../frame-index.md), [the host integration guide](../implementation-guide.md)
and the [public API walkthrough](../../example/project/README.md) together.
The walkthrough is an independent RAEP client and host, not a reusable harness.

## Responsibilities

| The consumer can remove | Keep this instead |
| --- | --- |
| Native WebSocket and HTTP/SSE handshakes, framing and request transport | Use the provided network carrier. Let RAEP check the protocol and carrier through one client. Endpoint selection and credentials still belong to the application. |
| A second frame model, response correlator or stream decoder | Use `raep_types` envelopes and `raep_client::Client`. Responses and observations are independent: either can arrive before the other. |
| Application reassembly of text and structured message fragments | Use `raep_client::MessageAssembler` and retain completed messages in the application's model. Do not treat an execution receipt or ACK as a completed message. |
| Independent sequence, ACK and replay trackers | Confirm each processed event after applying it, then send the confirmed cursor with `acknowledge_confirmed`. Save any persisted position only after successful application processing, not when the carrier first reads it. |
| Legacy session/turn/attachment wire translation | Bind through `Request::Attach`, create or select a session through its typed target, then use `Request::Submit`, `Request::Cancel`, and the typed interaction and resource contracts. Keep host-specific IDs distinct from RAEP IDs. |

Use one `Client` for each independently controlled attachment. Reopen a
carrier and pass it to `Client::reconnect`; use the client's confirmed cursor
for recovery. Treat a typed replay gap as an interruption, not a replacement
cursor. Handle the required application choice (e.g. restore a host snapshot
or select another session). Unanswered requests are not proof of failure;
respect the typed outcome and host idempotency contract before retrying an
effect. Explicitly end the attachment and close its connection.

Auth policies, session ownership decisions, effect authorization, cancellation
behavior, provider orchestration, and durability remain with the host. A caller
runs an agent by using public RAEP requests, not by implementing the host.
An optional client-side adapter may translate view state and configuration
without owning wire encoding, transport, receipt correlation or replay.
The portable client also remains usable with a platform's own minimal
`Carrier` where the supplied native carrier is not available.

## Interactive input without a second client

Keep one task in charge of the portable `Client`. With the native carrier,
select between the next `client.receive_selectable()` and a bounded channel
of application commands. If a command wins, send it from the same task and
select again. A dropped **pending read** in this API preserves the
connection, attachment, partial transport input and all protocol cursors.
It does not give the application another reader or a second request table.
See the [interactive client example](../../example/project/src/bin/client/conversation.rs).

Check the resulting correlation when receiving the command's response.
Apply observations in order before confirming them, including interaction
requests and events that arrive before a receipt. A cancellation or
interaction response is an ordinary authorized command, not a local change
to the execution or stream. Keep command delivery bounded and avoid
permanently prioritizing it over observations.

The opt-in read API is available only for carriers that guarantee a
cancel-safe read. Do not mark a custom carrier safe unless it preserves
partial frames and pending setup across cancellation. A terminal read
error or a dropped **write** still needs the normal reconnection and
uncertainty handling. Do not put sends in a selection branch that can
cancel them unless that ambiguity is intended.

## Norte Code migration boundary

The current Norte Code adapter is not just a carrier: its public surface also
describes history, catalog, configuration, job control, import/export,
MCP, secrets, skill and plugin features. Do **not** recreate those features as
standard RAEP requests. Keep them as host-domain operations (discovered with
their exact contract versions, and invoked through RAEP) or as non-RAEP
management APIs when that is already the boundary.

The CLI/TUI should consume [RAEP's network carrier](../../raep-net/README.md),
typed client, assembler
and transport-neutral errors directly. Only domain mapping belongs in the
existing CLI/TUI application: UI prompts, local validation, command names,
host operation choices and view rendering. Do not move the old frame
decoder, SSE buffer, correlation or replay logic to another Norte Code crate.
A browser adapter, if needed, only implements transport I/O; it must not
replace `raep_client::Client` or its semantics.

The walkthrough demonstrates the wire-side replacement without a harness
client crate. It does not modify or migrate Norte Code, and does not claim
legacy host endpoints understand RAEP 2.0 unchanged. A host must implement
the product-specific contracts it intends its existing CLI or TUI to use.
