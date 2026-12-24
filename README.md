# RAEP · Remote Agent Execution Protocol

RAEP lets a client work with an agent it does not embed. A terminal can
submit a draft, show an approval request, disconnect and later recover the
result. A second client can observe the same work without acquiring control.
Neither client needs the host's prompt format, tool registry or database
schema.

**Status:** wire protocol **3.0** (draft); Rust packages **0.2.0**
(release candidate, not a publication announcement). These versions are
independent. Match the protocol in negotiation, not by comparing Cargo
versions.

## Try a complete exchange

From a checkout of this repository with Rust 1.89 or later and local sockets:

```sh
cargo test --locked -p raep-example --test walkthrough
```

The test runs a copy editor and a separate client on loopback in four
scenarios: scripted decisions and real stdin over each of WebSocket and
HTTP/SSE. The client discovers the editor's own
operations, approves a Unicode edit, cancels another and reconnects to
recover an unconfirmed terminal event. No model account or external database
is required. To make the decisions yourself, follow the
[two-process walkthrough](https://github.com/JeanVydes/RAEP/blob/main/example/project/README.md).

For a smaller, in-process example, run:

```sh
cargo run --locked -p raep-conformance --example host
```

[This host](https://github.com/JeanVydes/RAEP/blob/main/raep-conformance/examples/host.rs)
registers one typed operation and one with explicit JSON Schemas. It uses a
trusted local caller, not a network authentication bypass to copy into a
deployment.

## What crosses the boundary

1. **Connect and negotiate.** The server offers mechanisms; the client and
   server agree on a usable subset for this connection. A transport choice
   is not a capability. Discovery lists visible agents and exact operation
   contracts. Neither negotiation nor discovery grants permission.
2. **Attach.** Create or select a session. An attachment binds a client to
   it as an observer or controller under current authority. The session can
   outlive the connection and contain multiple concurrent executions.
3. **Act and observe.** Submit input, answer an interaction or request
   cancellation. Match each response to its request. Independently consume
   the ordered public stream: message parts, tool activity, requests for a
   decision and execution outcomes can arrive before a response. A receipt
   is not a terminal outcome.
4. **Recover.** Process positions in order. The Rust client lets the
   application confirm progress locally, then send a cumulative ACK for
   the processed prefix it no longer needs to replay. On
   disconnect, authenticate and attach again after the last confirmed
   position. If retention no longer covers it, rebuild from an authorized
   host projection or start a new stream. Never jump to the high-water mark.

For example, after welcome, the `discover` case in the
[wire vectors](https://github.com/JeanVydes/RAEP/blob/main/vectors.json)
sends this frame (illustrative ID and timestamp):

```json
{
  "header": {"id": "f1", "version": "3.0", "timestamp": 1700000000000, "metadata": null},
  "message": {"type": "request.discover", "payload": {}}
}
```

The discovery response correlates to `f1`. A client can inspect a contract's
input and output schemas, resource scope, invocation mode and effect policy
before deciding to invoke that exact name and version. The editor's
`editor.count`, for instance, counts Unicode scalar values. It is not a
built-in method. Immediate results and prolonged work use the same admission
boundary; for prolonged work, distinguish a validated operation output from
the execution's settlement.

Optional mechanisms extend the exchange, for example by letting a controller
handle a client-side tool challenge or a viewer request a semantic
presentation. A view describes an action; rendering it never executes it.
Check the [wire reference](https://github.com/JeanVydes/RAEP/blob/main/docs/frame-index.md)
for the vocabulary and the actual connection for support.

## Bindings and Rust components

- **WebSocket:** upgrade at `/raep/v3/ws` with subprotocol `raep.v3`.
  One text message carries one JSON frame. Correlated replies and unsolicited
  observations share the socket. Event metadata identifies the session and
  stream, not the attachment. Use separate sockets for simultaneous
  attachments to the same stream; do not guess which one to acknowledge.
- **HTTP/SSE:** read hello from `/raep/v3/info`, POST negotiation and commands
  to `/raep/v3/commands`, and read observations from an attachment-scoped
  event stream. Authenticate every request. `Last-Event-ID` requests replay,
  not acknowledgement. Explicitly DELETE `/raep/v3/connection` on shutdown.

Both bindings serve the same semantics. Choose the smallest boundary you need:

| Task | Rust libraries |
| --- | --- |
| Model and validate an exchange | `raep-types` owns wire declarations and identities; `raep-core` implements protocol algorithms such as admission and ordered replay. |
| Connect a client | `raep-client` owns portable negotiation, correlation and delivery. `raep-net` supplies native Tokio network carriers. `raep-transport` provides portable codecs. |
| Serve an agent | Implement `raep-ports` against the host. Compose `raep-server` once and expose it through `raep-http` for either network binding. |
| Test continuity | `raep-memory` supplies volatile implementations. `raep-conformance` supplies test infrastructure, including a reusable journal suite. |

See the [network client](https://github.com/JeanVydes/RAEP/blob/main/raep-net/README.md),
[host integration guide](https://github.com/JeanVydes/RAEP/blob/main/docs/implementation-guide.md)
and [architecture](https://github.com/JeanVydes/RAEP/blob/main/ARCHITECTURE.md).
The protocol types are generic over `raep_types::Domain`: an application defines
its own agents, resources, session targets, messages, tools, reasoning, usage,
activities, interactions and presentation vocabulary. `raep-reference` supplies
the example vocabulary used by the tests and walkthrough; RAEP contains no
default domain vocabulary. Presentation keeps the negotiated `presentation`
mechanism and RAEP-owned view identity, revisions, bounds, authorization and
operation-reference checks.

The example and benchmark packages are workspace tools, not additional
runtime dependencies.

## Limits and trust

RAEP is not an agent loop, inference SDK, UI toolkit or storage engine. The
host owns credentials, authorization policy, private history, scheduling and
effects. Use authenticated TLS outside a trusted loopback demonstration.
An identifier, a resource reference or a visible event is not authority.

- A replay window is bounded. ACKs are not a backup, a claim of persistence
  or proof that a tool ran. Process recovery requires a host journal and a
  runtime able to reconcile uncertain effects. Memory storage cannot do this
  across restarts.
- A lost reply is not permission to repeat an effect. Keep the same
  invocation identity and content for an eligible retry; reconcile unknown
  outcomes first. Finite deduplication cannot guarantee exactly-once effects
  in an unrelated service.

## Implement or verify another peer

Read the [normative RFC](https://github.com/JeanVydes/RAEP/blob/main/rfc.md),
[JSON Schema for the reference domain](https://github.com/JeanVydes/RAEP/blob/main/schemas.json)
and positive and negative vectors **at the same revision**. The checked-in schema
and vectors instantiate `raep_reference::ReferenceDomain`; a deployment with its
own `Domain` generates its own schema from `raep_types::Frame<YourDomain>`. The links here
track `main`. The schema describes shape, not authorization, ordering or
recovery. Exercise those separately. From the workspace, with Python 3:

```sh
cargo test --locked -p raep-conformance --test independent_interop
cargo test --locked -p raep-conformance --test storage_conformance --test durable_process_restart
```

The first target exercises an independently implemented peer. The remaining
tests check journal behavior and restart with test storage, not the durability
of your deployment. Run the [journal suite](https://github.com/JeanVydes/RAEP/blob/main/docs/implementation/journal-conformance.md)
against your own backend.

[Verification setup](https://github.com/JeanVydes/RAEP/blob/main/CONTRIBUTING.md) ·
[Measured workloads](https://github.com/JeanVydes/RAEP/blob/main/docs/implementation/benchmarks.md) ·
[Release procedure](https://github.com/JeanVydes/RAEP/blob/main/docs/release.md) ·
[Changes](https://github.com/JeanVydes/RAEP/blob/main/CHANGELOG.md) ·
[Security policy](https://github.com/JeanVydes/RAEP/blob/main/SECURITY.md)
