# RAEP: remote interaction with agents

**RAEP 2.0 · Draft specification.** The [wire reference](docs/frame-index.md)
identifies the accepted version, message kinds, optional mechanisms and their
dependencies. The [JSON Schema](schemas.json) is the generated schema for the
reference domain (`raep_reference::ReferenceDomain`), including discriminators,
field names, encodings, bounds and nullability; it is not a universal domain
vocabulary. Each deployment generates its own schema from its `raep_types::Domain`
through `raep_types::Frame<YourDomain>`. This document defines behavior. The
[examples of accepted and rejected frames](vectors.json) are informative and use
the same reference domain.

A conforming implementation MUST satisfy the requirements below. MUST and
MUST NOT state requirements; SHOULD permits a justified exception; MAY
indicates a choice. Imperatives are requirements unless qualified. Examples
and paragraphs marked **Reference policy** illustrate choices, not additional
wire requirements. A server MUST NOT advertise an unimplemented mechanism.

To implement a peer, use the three documents together:

1. Choose a binding (§14), authenticate (§4) and negotiate (§3). An empty
   mechanism set means Core, not a failed handshake.
2. Decode against the root of the schema, not just a payload definition (§5).
   Check the wire reference for the frame's required support. Validate
   direction, correlation, authority and state separately: a schema-valid
   frame can still be unauthorized, out of order or a conflicting retry.
3. Keep distinct state for requests, executions and delivery (§§6–11).
   Apply §12 or §13 only for negotiated features. See §5 for a complete
   example and §§15–16 for failure handling and conformance.

## 1. Model

A **host** operates one or more agents or other domain resources. Its
**runtime** decides what they do. A **server** mediates remote interaction; a
**client** consumes it. A **connection** establishes a communication context.
A **session** identifies continued access to a domain target independently of
any connection. An **attachment** is an authorized binding to that session. An
**execution** is one instance of work. A session MAY contain concurrent
executions. Neither alternating turns nor a particular host history model are
assumed.

RAEP is domain-generic: the protocol owns the mechanisms, while each
deployment supplies a `Domain` vocabulary for agents, resources, session
targets, messages, content, tools, reasoning, usage, activities, interactions
and presentation. The protocol does not require a domain value to represent
an AI agent, inference message, token count or UI component. The examples and
`schemas.json` use a reference domain; another domain can use materially
different values without changing any RAEP mechanism.

A request asks for a decision or an action. A response reports that request's
outcome. An event records a public fact on an ordered stream. Controls manage
connection setup, delivery and liveness; they MUST NOT implicitly submit work.
Core covers a complete interaction and reconnection within server lifetime;
it does not guarantee survival of a server restart.

## 2. Identities and resources

Treat all identifiers as opaque, case-sensitive strings. Compare decoded
Unicode scalar sequences exactly, without normalization, trimming or numeric
conversion. Respect the per-field constraints in the schema. Never substitute
an empty identity for absence. Identity domains remain distinct even when
their text coincides. An attachment is not a connection, a message is not
an execution, and a frame ID is not an invocation ID.

An extension name consists of at least two dot-separated ASCII components.
Each starts with a lowercase letter; further characters are lowercase
letters, digits, underscores or hyphens. An unqualified future standard name
is not an extension. A contract name and an exact opaque version together
identify a contract. No lexical order implies compatibility.

Resource references identify the type and identity of their target. An
extension resource includes its namespaced class. Resolve the reference under
the current principal and action; do not infer existence, ownership or access
from receipt of a reference. Resource retrieval is a public projection, not
access to a runtime object.

## 3. Version and negotiation

Every header, including the first handshake frame, MUST carry the exact
string `"2.0"`. Reject other versions and incompatible envelope shapes
before admission. There is no implicit downgrade or alias translation.
The route, WebSocket subprotocol, implementation's `server_version`, library
release and individual operation contract versions do not select or
override the wire version.

The server offers mechanisms and effective limits in hello. The client
identifies itself and offers its supported mechanisms in negotiate. Welcome
identifies the resulting connection and its operational set. Authentication
is required before access to protected information. Do not treat the server's
initial offer or the client's offer as agreed support.

Domain vocabulary identity is negotiated explicitly: Hello, Negotiate and
Welcome carry `domain: {"name": <namespaced name>, "version": <exact opaque
version>}`. The domain name is independent of the RAEP wire version and is
stable across vocabulary versions; the domain decides compatibility between
versions through its typed contract. A client MUST reject an incompatible
server identity before sending a domain-dependent request, and a server MUST
reject an incompatible client identity before Welcome or any admission.
Reconnect negotiates again and repeats the check. A successful decode or a
matching JSON Schema does not prove semantic compatibility. RAEP 2.0 does not
provide legacy-domain fallback; both peers MUST use a compatible `Domain`
contract. `schemas.json` describes only the reference domain. Persisted state
carries its exact creating domain identity and MUST be rejected, not
reinterpreted, when opened by another identity or vocabulary version.

Start with installed mechanisms enabled by configuration. Intersect with the
peer's recognized offers. Repeatedly remove each entry missing any required
dependency until no entry changes. Match extensions by exact name only.
Ignore a well-formed unknown standard offer; reject invalid names. A client
MUST reject a welcome that exceeds either offer, includes unrecognized support
or omits a dependency. Both parties enforce the resulting set for the
connection, including checks on nested actions. A new connection negotiates
again. Negotiation is not authorization.

The two offers are arrays of names. The agreed set in `control.welcome`
has separate `standard` and `extensions` arrays, each with unique entries.
Core and the binding are not array entries. `max_frame_bytes` counts the
entire encoded JSON object in UTF-8, not characters or transport headers.
Reject a zero frame limit: no handshake can fit.
`replay_buffer_events` is a ceiling per stream, not a promised replay depth.
Use local limits even before hello. Never repeat the handshake inside an
established connection.

## 4. Security and authority

Authenticate the peer using the binding's protected channel. A principal has
a subject and an optional tenant; the absence of a tenant is significant.
Compare the pair structurally. Never use a client-supplied identity as proof
of authentication. Credentials, private reasoning, private history and
internal failure details MUST NOT be disclosed in frames or diagnostics.

Authorize each action against the authenticated principal and actual resource.
A standard action and a registered operation occupy separate authority
domains even if their names coincide. Discovery MUST NOT disclose inaccessible
descriptors. Prior discovery does not authorize a later invocation.
Revalidate access on reconnect, expiry or replacement. An observer cannot
assume control by submitting a controller's attachment identifier.

Attach explicitly requests creation for a domain-defined target or access to
an existing session. The creation target is opaque to RAEP; a domain may use
an agent identity, a service route or any other typed target. The result
identifies the granted binding and stream. Reject requests outside the granted
mode. Acquisition requires a vacant controller slot.
Replacement requires renewed control authority and an atomic match against
the expected live attachment. A stale expectation leaves the current controller
unchanged. A successful replacement invalidates the former authority before
allowing control by its successor. Detach releases one binding. Disconnect ends
transport access. Close requests session closure. Cancel requests cessation of
work. None is an implicit substitute for another.

For ordinary creation use `create`, `acquire_controller` and no resume cursor.
For `existing`, choose `observe`, `acquire_controller` or `replace_controller`
with the expected attachment ID. An observer cannot create a session.
Check control before closing, cancelling or steering. Require a controller
with interaction authority to submit, answer challenges, stream input or
transfer content. For an operation, enforce the descriptor's scope on its
actual resource; an operation with side effects also requires control.
Verify that addressed subresources belong to the bound session. Recheck
observation access for reads, delivery, ACK and replay. A former controller
retaining observer access no longer has control, even on the same socket.

A `scoped_create` target uses the same Attach request and
`acquire_controller` without a resume cursor. It is available only when both
peers negotiate `scoped_create`. Its bounded opaque octets carry the original
admission lifetime evidence delivered by the authorized host. Neither
negotiation, possession, decoding nor discovery establishes a grant. The
server MUST establish current scope and verify the original evidence before
any Create receipt lookup or reservation. A protected request without usable
evidence must not fall through to an unprotected Create. A replay must also
order the final attachment grant against the original lifetime. The client
MUST NOT replace the evidence or retry as Core Create. An implementation
without these guarantees MUST NOT offer the mechanism. A server that recognizes
only the target shape rejects it without querying receipts or dispatching work.

For a supported lifetime, the host and server MUST agree on a stable operation
namespace independent of bearer evidence. The original lifetime MUST remain
current through settlement of the Create and final binding for fresh or
recorded requests. Receipts for an eligible lifetime MUST NOT be expired or
evicted into fresh execution. Confirmed retirement may release that lifetime's
settled Create receipts only; active, abandoned or uncertain attempts cannot
be silently forgotten. Retirement is not session closure and a retirement
acknowledgment is not confirmation or denial of any external effect.

Treat all peer data as untrusted, including diagnostic and presentation
strings. Do not execute embedded markup or grant authority from it. Bind
credentials to the intended endpoint; never put them in URLs or forward
them across origins. Use authenticated encryption (HTTPS/WSS) on exposed
networks. A loopback example is not a deployment security policy.

## 5. Framing and forward compatibility

A frame is one UTF-8 JSON object conforming to the linked schema. The header
carries the version, frame identity, signed Unix timestamp in milliseconds and
the metadata for that message family. The timestamp is not a sequence number
or evidence of freshness. Preserve integer precision; do not round through a
floating-point representation. The message discriminator selects exactly one
payload. Decode the complete frame under the effective byte limit before any
effect. Reject an incompatible payload, missing correlation or invalid identity.

Use `header.metadata: null` for requests and controls. A response carries
`metadata.request` equal to the **frame ID** it answers, even when rejecting
a control. An event carries `metadata.session`, `metadata.position` and
optional `metadata.request`. The exact `message.type` selects the shape of
`message.payload`; do not substitute a missing payload for an empty object.
Honor required keys, explicit nullability and closed objects in the schema.
Emit unambiguous objects with unique member names.

For typed integer fields emit decimal JSON integers, without a fraction or
exponent. Enforce the indicated width even when a validator treats `format`
as annotation: `uint8`, `uint32` and `uint64` range from zero to 2^8−1,
2^32−1 and 2^64−1 respectively; `int64` ranges from −2^63 to 2^63−1.
Apply stricter field constraints as well: a sequence starts at **one**.
For `double`, use finite binary64 values. A schema validator alone may
accept numeric representations a typed decoder cannot read.

Keep a bounded pending map keyed by frame ID. Do not reuse an outstanding
ID. Resolve a pending request only once, by correlation and a compatible
response, not arrival order. A missing or unknown correlation MUST NOT
settle other work. `response.rejected` is the common negative answer.
For success, the following pairs omit the `request.` and `response.` prefixes:

- `discover` → `discovery`; `attach` → `attached` (check requested role and
  any existing session ID); `detach` → `detached` for that binding;
  `close` → `closed` for that session.
- `resource` → `resource`; `presentation` → `presentation`. Check the target.
  `submit` → `accepted`; `invoke` → `invoked` in the declared mode;
  `cancel` → `cancellation_requested` for that execution.
- `respond_interaction` → `interaction_received` for that interaction;
  `steer` → `steered` for that execution and invocation;
  `stream_input` → `input_received` for that message;
  `transfer` → `transferred`.

Events can arrive before a reply, after it or on replay when the request
is no longer pending. A related event never consumes a pending request
slot. Its optional request correlation does not replace stream ordering.

Unknown standard requests MUST NOT execute. Unknown responses or controls
cannot advance correlation, negotiation or authority. A client MAY ignore
an unfamiliar explicitly namespaced observation while still processing its
position. If an unknown message prevents safe interpretation of order,
authorization or completion, report a protocol error and suspend the affected
flow; do not acknowledge the unprocessed position or invent a result.

### Example: one Core exchange

Each block below is one complete frame; whitespace is illustrative.
The authenticated server offers Core. The client accepts it, and the
server issues a connection ID.

```json
{"header":{"version":"2.0","id":"h","timestamp":1700000000000,"metadata":null},
 "message":{"type":"control.hello","payload":{"server_version":"sample",
 "domain":{"name":"raep.reference.agent","version":"1"},"capabilities":[],
 "limits":{"max_frame_bytes":65536,"replay_buffer_events":10}}}}
```

```json
{"header":{"version":"2.0","id":"n","timestamp":1700000000001,"metadata":null},
 "message":{"type":"control.negotiate","payload":{"client":"c",
 "domain":{"name":"raep.reference.agent","version":"1"},"capabilities":[]}}}
```

```json
{"header":{"version":"2.0","id":"w","timestamp":1700000000002,"metadata":null},
 "message":{"type":"control.welcome","payload":{"connection":"k",
 "domain":{"name":"raep.reference.agent","version":"1"},"capabilities":{"standard":[],"extensions":[]}}}}
```

The client already knows the domain creation target (shown here as the
reference domain's agent ID). It creates a session and acquires control. No
position has been allocated yet.

```json
{"header":{"version":"2.0","id":"a","timestamp":1700000000003,"metadata":null},
 "message":{"type":"request.attach","payload":{"target":{"create":"agent"},"invocation":"i1",
 "access":"acquire_controller","after":null}}}
```

```json
{"header":{"version":"2.0","id":"b","timestamp":1700000000004,"metadata":{"request":"a"}},
 "message":{"type":"response.attached","payload":{"session":"s1","attachment":"a1",
 "mode":"controller","stream":"s","high_water":null}}}
```

The client submits work. The response answers frame `q`; it does not settle
execution `e`. The first event is processed and acknowledged independently.

```json
{"header":{"version":"2.0","id":"q","timestamp":1700000000005,"metadata":null},
 "message":{"type":"request.submit","payload":{"attachment":"a1","invocation":"i2",
 "message":{"id":"m","content":[{"text":"Hello"}]}}}}
```

```json
{"header":{"version":"2.0","id":"r","timestamp":1700000000006,"metadata":{"request":"q"}},
 "message":{"type":"response.accepted","payload":{"execution":"e"}}}
```

```json
{"header":{"version":"2.0","id":"v","timestamp":1700000000007,
 "metadata":{"session":"s1","position":{"stream":"s","sequence":1},"request":"q"}},
 "message":{"type":"event.execution","payload":{"execution_id":"e",
 "observation":{"kind":"lifecycle","value":{"phase":"admitted"}}}}}
```

```json
{"header":{"version":"2.0","id":"k1","timestamp":1700000000008,"metadata":null},
 "message":{"type":"control.ack","payload":{"attachment":"a1","position":{"stream":"s","sequence":1}}}}
```

## 6. Messages and streaming

Messages, content and content parts are domain-defined values. The protocol
owns their admission, correlation, ordering, streaming positions, explicit
finish/abort, authorization hooks and bounds; the domain owns their structure
and semantic validation. A visible message need not correspond to a provider
request. A structured value is not an instruction to configure inference.
Domain values that reference resources must report those references to the
authorization boundary, and media resolution MUST require separate access
checks, media-class validation and size limits. A reference MUST NOT
automatically initiate a network fetch.

For the reference domain's output, open a message within the indicated
execution. Add each new part at the next zero-based index. A text delta names
an existing text part and the exact length already received in UTF-8 bytes.
Append only at that offset. Never coerce nontext parts to text. Close ends
assembly. Suppress replayed positions before assembly. Reject a second opening,
noncontiguous index, wrong offset, delta after close or duplicate close at a
fresh position. On a sequence gap, recover continuity before applying further
deltas. Bound concurrent open messages and assembled bytes independently of
frame size. Release buffers at closure, failure or abandonment.

## 7. Execution and observation

Admission confirms an execution identity, not success. Admitted work may
queue, become active, enter cancellation or settle directly. Queued work may
activate, enter cancellation or settle. Active work may enter cancellation or
settle. Cancelling work may settle. A settled execution never reopens.
An identical replay is not a fresh transition. Reject contradictory outcomes
and late transitions without altering the confirmed result.

A cancellation receipt confirms a request, not a stopped execution. Only a
runtime-confirmed cancellation settles as cancelled. Completion or failure may
win a race with cancellation. Losing the connection or dropping a future does
not prove cancellation, failure or rollback. A `response.closed` ends
admission for that session; already admitted executions can still publish
terminal events. Keep delivery open to drain those events if needed.

Activities may overlap without changing lifecycle. A tool observation relates
a request, started, domain-defined progress and domain-defined settlement by
domain tool identity. Observing a tool does not authorize executing it.
Reasoning is only what the host elects to expose. Usage is a domain-defined
value; measurements can be absent and absence MUST NOT be represented as
zero. None of these observations requires a separate capability, and RAEP
does not interpret their domain fields.

## 8. Interactions

Associate each open interaction with its identity, execution, expected reply,
authority and expiry. Recheck all of them at response time. The domain defines
the challenge and answer vocabulary and supplies a mandatory typed `accepts`
check; the protocol MUST invoke it before claiming a challenge. In the
reference domain, approval answers carry a decision, not an execution grant,
an input request accepts content, a client tool result must match its call,
and an extension answer must match the challenged name. Reject mismatches
without consuming the challenge. Resolve at most once. Replaying an identical
invocation may reproduce its receipt; a contradictory response cannot replace
a resolution. Expiry or
revocation prevents further use. The host decides how to act on the answer.

## 9. Operations

Discover a descriptor before invoking its exact contract on a supported
resource. Honor required mechanisms, scope, invocation mode, side effects and
idempotency. No discovery metadata grants authority. A registration MUST
validate and compile bounded Draft 2020-12 input and output schemas before
exposure. Resolve references locally; never fetch network or file targets.
Reject invalid schemas without installing a partially usable descriptor.

**Reference policy.** Use bounded, acyclic `$ref` JSON Pointers beginning
with `#/` and no percent escapes, targeting object or boolean schemas in
the same document. The reference registry rejects missing targets, dialect
changes, `$id`, dynamic and recursive references, and exhausted traversal
budgets. This is a restricted profile of Draft 2020-12.

A descriptor's `requires` must be a subset of the connection's negotiated
set. A namespaced contract ID alone does not imply a required capability
of the same name. A negotiated extension alone does not grant access to
any operation or select a version.

Validate authorized arguments before effects. An `immediate` operation
returns validated output in `returned`. An `asynchronous` operation returns
an execution ID in `started`. This is an ordinary execution: observe it,
cancel it and recover it through the same mechanisms as submitted work.
Publish exactly one validated `event.operation_result` against the exact
contract and execution before successful settlement. An output alone does
not settle the execution.
A mismatched result mode or invalid output is never a successful operation.
If an effect may already have happened, preserve that uncertainty rather
than allowing a fresh automatic retry.

## 10. Invocation identity and recovery

Scope an invocation to the authenticated principal and target. Distinguish
the invocation from its content fingerprint. Include the operation or action,
exact version, target, arguments and effect-relevant preconditions; exclude
retransmission IDs and timestamps. Use an unambiguous deterministic encoding
and preserve it across recovery. A retry can use a fresh frame ID, not a
fresh invocation identity to bypass an unresolved outcome.

Reserve before dispatch. Same identity with different meaning is a conflict.
Same work in progress must not start twice. A retained settlement may be
replayed under renewed authorization. If the outcome is indeterminate,
reconcile first. A non-idempotent effect must not be repeated merely because
the response was lost. Request-key idempotency requires the same key and
content. Natural idempotency describes the operation itself; it does not
remove authorization, conflict checks or admission limits. Protocol
deduplication cannot make arbitrary external effects exactly once.

If the submit reply in §5 is lost and deduplication still applies, retry
with a new frame ID and the same `i2`, session, message ID and content.
Do not assume that a receipt survives expiry or a volatile server restart.
Reconcile first if replay safety is uncertain. Rebind first if needed;
recheck current access on the new binding. The attachment ID is not part
of the submit fingerprint. A changed message under that invocation
conflicts. In contrast, an attach request's target, access (including
any expected controller) and `after` are semantic inputs: a changed
resume point is a new attach intent.
Use a distinct invocation for each fragment, finish and abort; reuse it
only for retransmission of the same command. Fingerprints are local
comparison data, not fields a remote peer has to reproduce.

Deduplicating session creation is not a promise to return the same
attachment. An attach to an existing session rechecks authority, retention
and controller availability. Do not rely on an earlier binding ID or
assume the controller slot is vacant after a lost reply.

## 11. Delivery

Order is per stream, not global. One sequencing authority assigns contiguous
positions with checked increments. Never wrap or saturate a sequence.
Stop publication on exhaustion. Suppress already applied positions. A later
position beyond a missing predecessor signals a gap, not permission to skip it.

### Projection

For every delivery, including replay, first require current authority to
observe the session. Loss of session access stops delivery. Within that
authorized stream, project each position for the current recipient. Check
the negotiated mechanism, binding mode and resource permission before
disclosing restricted observations. Only a controller with permission to
interact receives an open challenge, including approval and input. A
client-tool challenge also requires negotiated client tools; an extension
challenge also requires its negotiated extension.
An operation result requires visibility of the exact contract, its required
mechanisms and permission for the corresponding resource.

If the position is visible but its contents are not, deliver a Core
`event.withheld` with payload `{}`. Keep the original session, stream and
sequence; set metadata.request to null. Never include the hidden kind,
execution, arguments, resource, reason or result. This does reveal that a
position exists. Do not use the marker where even that fact is private.
It is a per-recipient projection, never a host observation, a new stream
position or a replacement for the authoritative event in durable storage.
A client processes the marker in order and MAY acknowledge it like any
other processed position. It MUST NOT infer an outcome, settle a pending
request, resolve a challenge or execute an action from that marker.

### Processing and acknowledgement

An ACK is a **cumulative declaration by the receiver**: it has processed
the contiguous prefix through that position on this attachment and no
longer relies on replay of that prefix. Processing here means accepting
the authorized observation at the receiver's chosen handoff point, including
deliberate handling of a permitted omission. Reading bytes or decoding a
later frame does not by itself establish this. ACK is not evidence of
execution success, application of an effect, persistence or a runtime
decision. Local confirmation does not transmit an ACK. A client that needs
crash-safe processing must make its own handoff and cursor crash-safe before
relinquishing replay.

Keep these positions distinct:

- **Emitted** (server): initialize at the accepted attach cursor. Advance
  only on contiguous handoff to this binding's carrier, not on publication,
  queueing or a read from the log. This is a ceiling, not proof of receipt.
- **Processed** (client): advance only over the contiguous prefix safe to
  resume after. Never use receipt of a later event to cross a gap. Preserve
  enough local state to interpret the suffix, e.g. an open message's bytes.
- **Acknowledged** (server): accept `control.ack` only for the current
  authorized binding and its stream, no further than emitted. Advance
  monotonically. Older or duplicate valid ACKs do not increase progress.
  Reject stale bindings, malformed or mismatched positions and attempts to
  acknowledge unseen data without releasing that data.

**Reference policy.** The client tracks received and processed positions
separately. It requires explicit in-order confirmation of the matching
delivery on the current binding before sending an ACK. For example, if
received through 8 but confirmed through 6, acknowledge through 6 at most.
After interruption resume strictly after 6, not 8. No additional processing
confirmation frame exists.

### Replay and retention

To reconnect, authenticate, negotiate and attach again. An explicit
`after` identifies a stream and the last position **excluded** from replay.
Absent or null means origin; never encode sequence zero. Check stream and
retention before granting or replacing control. On an existing attachment,
`control.replay` can rewind to a retained boundary or resume at the current
emitted position; it cannot fast-forward past emission. Reset emission to
the accepted cursor, not the ACK floor. Replay neither acknowledges data
nor restores already evicted positions.

Let P be the requested sequence (conceptually 0 at origin) and H the last
allocated sequence (conceptually 0 before first publication). Eviction never
reduces H. Check these cases on the same stream in order:

1. P > H: reject a future cursor (`invalid_precondition`).
2. P = H: the suffix is currently empty; delivery can wait for new events.
3. P < H: the retained suffix must include P + 1 through H. If it does not,
   return `replay_unavailable` with an authorized `replay_gap`: the stream,
   earliest retained sequence (absent for an empty buffer) and high-water
   mark (absent before first allocation). Neither bound is a replacement
   cursor. Do not return a truncated suffix as if it were complete.

For example, with 3 through 5 retained, `after` 2 is sufficient; `after` 1
is a gap, and 5 is caught up. An unavailable prefix requires recovery from
an authorized current projection or a new stream, not fabricated events.
A replay log is not conversational history. Responses and connection-local
controls are not replayable session events.

ACK permits reclamation for that consumer; it neither orders immediate
deletion nor guarantees that unacknowledged positions remain available.
Enforce bounded retention and report any resulting gap, including when
another consumer can still proceed.

**Reference policy.** In the in-memory window, attachment registration
seeds a consumer's progress with its validated cursor without itself evicting
events. On ACK or removal, reclaim through the minimum progress of remaining
registered consumers. Removing the last one does not flush the window.
With two consumers at 6 and 4, ACK-based reclamation can reach only 4.
Hard event-count and byte limits can independently evict a position even
before every consumer acknowledges it. Neither this algorithm nor a fixed
retention duration is required of other stores.

## 12. Durability

Core retention is bounded and volatile. Negotiated durable recovery requires
persisted reservations, receipts, retained events, high-water marks and
pending reconciliation. Validate the ownership fence atomically with each
mutation. Commit correlated acceptance, publication and pending-work changes
as a unit when their guarantees depend on each other. After restart, fence
previous writers, recover the retained tail and reconcile outstanding work
with the runtime before repeating any possible effect. Failure to reconcile
is an indeterminate outcome, not evidence that no work started.

## 13. Optional mechanisms

Only negotiate a mechanism when it is actually usable. The generated index
defines the inventory. In addition to durability:

- Steering addresses active work. Receipt, deferral, application and rejection
  are different observations; only confirm application on runtime evidence.
- Client tools use the same interaction lifetime, authority and resolution
  rules as other challenges. A tool observation alone never requests execution.
- Incremental input uses one message identity and contiguous zero-based
  part indices. `part` carries one content part. Admit work only on explicit
  `finish`; `abort` discards pending input.
- Content transfer uses zero-based byte offsets. `data` is a nonempty array
  of octets, not base64. Respect both its schema bound and the frame limit
  after JSON encoding. Check each fragment and total size; reject gaps,
  overlap or continuation after `finish` or `abort`. Transfer is not
  permission to consume a resource.
- A semantic view is a bounded, versioned projection whose root is the
  domain-defined presentation value. RAEP owns view identity, revision,
  resource correlation, authorization, delivery, replay, overall limits and
  the check that every operation reference in the view names an authorized,
  applicable, negotiated contract for its exact target resource. Root and
  fallback share one aggregate node budget; complete serialized size and
  operation-reference cardinality are bounded incrementally by RAEP. The domain
  MUST validate its own structure and report every operation reference and
  target resource through a mandatory typed boundary; decoding alone is never
  validation. Authorizing a view never authorizes a later invocation.
  Diagnostic representations MUST NOT serialize or expose opaque domain
  values. Its negotiated query returns a
  correlated response rather than inventing a stream position. Published view
  updates are sequenced events. Discard stale revisions and validate before
  rendering. Check actions like ordinary invocations. Ignoring a view must not
  prevent using the operation catalog.

## 14. Bindings

WebSocket and HTTP with server-sent events are transport bindings. Neither
belongs in the negotiated mechanism set. Authenticate the WebSocket
upgrade and every HTTP request (including info) with a single
`Authorization: Bearer <credential>` header. The connection ID names a
negotiated context, not an individual HTTP request or TCP socket. Use one
active delivery reader per attachment, bounded writers and explicit shutdown.
Transport loss does not alter the last processed cursor. Transport keepalives
do not acknowledge positions. An HTTP status or successful socket write
alone cannot confirm a semantic effect.

### WebSocket

Upgrade at `/raep/v2/ws` with subprotocol `raep.v2`. Require successful
subprotocol selection. Exchange one JSON frame per text message. The server
sends hello, the client replies with negotiate, and the server sends welcome.
Reject binary application messages. WebSocket ping and pong are not RAEP
frames. Do not admit application work before welcome. A successful attach
starts delivery on this socket. Use one socket reader to demultiplex by
session and stream, not by whichever request was sent last. Event metadata
does not identify the attachment. Clients SHOULD use separate sockets for
simultaneous bindings to the same session stream. Never guess which
binding to acknowledge.

A successful ACK, heartbeat or replay does not produce a semantic response.
Replay pauses the socket's read from that attachment during admission.
Reject a second simultaneous replay for the same attachment as a conflict.
Socket closure releases the connection context. Renew credentials by
reconnecting, not by sending a refresh frame.

If delivery fails *after* successful attachment while the socket remains
usable, the server stops that reader and sends the unsequenced control
`control.delivery_interrupted` with the affected attachment and typed error.
Only the server may send this control. It has null header metadata, not a
request correlation. It is neither a second response to attach nor an event,
ACK, session close or cancellation. Other readers remain independent.
A request or replay control rejected during admission still receives an
ordinary correlated rejection, not a delivery interruption.

Match the notice to the current binding before changing delivery state.
Preserve the last confirmed cursor. For replay unavailability, check the
reported gap against the bound stream and follow section 11; never advance
directly to the advertised high-water mark. Do not wait for more events or
send replay to a stopped WebSocket reader. Detach and reattach if permitted,
or reconnect and reauthorize. The notice does not itself release ownership
or guarantee that the attachment is still authorized.

### HTTP and server-sent events

Obtain hello with GET `/raep/v2/info`. POST the negotiate frame as
`application/json` to `/raep/v2/commands` to obtain welcome. POST subsequent
commands to the same resource with `x-raep-connection-id` set to the identity
from welcome. Use GET `/raep/v2/sessions/{session_id}/events` with
`Accept: text/event-stream`, that connection header and
`x-raep-attachment-id` identifying the current binding. Decode each SSE data
value as a JSON frame, not one frame per TCP read. Authenticate each request
and bind the connection to the same principal. Neither header is a credential.
End delivery when either the connection authority or the GET credential
expires. Authenticate DELETE `/raep/v2/connection` with the current bearer
and `x-raep-connection-id`. Success (204) releases only that connection and
its attachments; it does not close sessions or cancel running work.

Send each identity header once as a single textual value. Issue portable
header-safe connection and attachment IDs on this binding. Encode the
session ID as one escaped UTF-8 path segment, not as an untrusted path.
Avoid dot segments (`.` and `..`); do not silently rewrite identifiers
to make them fit a carrier. This does not narrow the JSON identity grammar.

A successful info, negotiation or request returns 200 with one JSON frame.
A successful POST of ACK, heartbeat or replay returns 204 without a body.
A POST of replay cannot replace an active WebSocket or SSE reader on
that attachment: return 409 with a correlated conflict rejection instead.
ACK remains available during delivery. To move an SSE cursor, close the
stream and either POST replay before reopening or reopen with
`Last-Event-ID`. That header is a canonical positive decimal sequence
(no sign or leading zeroes) on the binding's
current stream. Treat it as replay strictly after that position, never as
authority or acknowledgement. Without that header, opening a reader on
the existing binding continues its current emission cursor; it does not
implicitly rewind to the client's last processed position. Do not let
automatic SSE reconnection skip unprocessed records.

A successful events GET opens a 200 `text/event-stream` response. Decode
UTF-8 incrementally, including split characters and line endings (LF, CRLF
or CR). A blank line terminates a record. Join multiple `data:` values with
LF. The result must be one complete event envelope. Require `id:` equal
to its numeric sequence and `event:` equal to the exact `message.type`,
including `event.`. Check session and stream against the binding. Reject
missing or inconsistent fields before processing. Bound record overhead
separately from JSON bytes. Comments and retry hints carry no position.

On an already open SSE response, a delivery failure ends the stream.
SSE does not inject a WebSocket control into the sequence of events. A
client must reauthorize and resume from its confirmed position; a rejected
resume reports a typed error before a new stream opens.

### HTTP connection lifetime

Closing an SSE reader or losing a single HTTP request does not detach,
acknowledge, cancel or release the negotiated context. Use DELETE when
finished. A fresh credential for the same principal cannot extend the
connection's original authority. If welcome is lost, the client has no
usable connection ID; negotiate again rather than guessing or using the
client ID. Bound outstanding negotiations and reclaim abandoned state
without allowing a different principal to claim it. No first-use interval,
heartbeat cadence or active idle timeout is negotiated by this protocol.

**Reference policy.** The HTTP server initially registers the context as
unclaimed. The first successful lookup by connection ID with a live credential
for the same principal claims it, even if a later command check fails.
Lookup must occur **before** 30 seconds from issuance and before credential
expiry, whichever comes first. Invalid credentials or a different principal
do not claim it. Later negotiations reclaim expired unclaimed slots before
capacity admission, atomically with respect to first use. This is lazy
reclamation, not a timer or a lease renewed by heartbeats. The 30-second
deadline no longer applies after claim. A claimed connection abandoned
without DELETE can still occupy capacity until credential expiry or explicit
server release; closing the last reader is insufficient. The WebSocket
binding instead releases its context when the socket closes.

### Resumption

Both bindings resume via the attachment's after position. Absence means
origin, not the latest position. Validate the cursor and retention before
replacing an existing controller. An attachment's returned high-water mark
does not acknowledge or prove receipt of any event.

## 15. Limits and failures

Enforce limits before expensive parsing, traversal or dispatch. Bound bytes,
depth, item counts, outstanding requests, retained data, per-principal work,
queue depth, response deadlines and lifetimes. Limit traversal separately
from returned page size. Never advertise a limit exceeding what can actually
be served. Bound slow receivers independently; terminate a stalled delivery
rather than silently dropping required positions.

Use the schema's error code, not diagnostic text, to classify a rejection.
Distinguish malformed input, unsupported behavior, absent negotiation, failed
authentication or authorization, unmet preconditions, identity conflict,
exhaustion, timeout, backend failure and uncertainty. If a request cannot be
correlated safely, reject at the binding rather than inventing a response ID.
Reject an invalid but correlatable established control with
`response.rejected` referring to its frame ID. Never treat a timeout alone
as proof of nonexecution.

**Reference policy.** For HTTP, an encodable rejected command with safe correlation
returns a `response.rejected` frame even on a non-2xx status. Earlier
failures (authentication, connection lookup or undecodable frame) and
pre-stream GET errors can return a bare schema `ProtocolError`, with no
frame metadata. A reply too large to encode can also produce an unframed
429 **after** dispatch. Infrastructure errors may carry no JSON. Inspect
the body within limits; never infer correlation from the status alone.
The reference mapping is:

- 400 malformed request or protocol violation; 401 authentication or invalid
  connection; 403 forbidden; 404 not found.
- 409 conflict, indeterminate outcome, unavailable replay or cancellation;
  412 invalid precondition; 422 unsupported behavior, missing capability or
  extension error.
- 429 resource exhaustion; 502 backend failure; 504 timeout.

Check the typed error before deciding to recover, reauthorize or retry.
A rejection with an indeterminate outcome is not permission to repeat an
effect under a fresh invocation.

## 16. Conformance and evolution

State the role (client or server), exact wire version, supported bindings
and optional mechanisms in a conformance claim. Core behavior is required
on each claimed binding. A syntax-only codec is not a conforming peer.

Validate the Draft 2020-12 schema with local references only. The checked-in
schema is generated for the reference domain; a deployment generates its own
schema from its `Domain` type. For each vector, test its `frame` against its
`valid` flag, not the wrapper. A positive example tests representation, not
whether sending that frame at an arbitrary point would be legal. Then exercise real peers through
discovery, attachment, work, observations, cancellation,
reconnect, replay and unknown extensions. Test negative authority decisions
and conflicting retries. Each negotiated mechanism requires operational
evidence. A durable implementation additionally needs restart and fencing
tests, not just a volatile journal.

Include at least one independent peer. Exercise stale authority, event
before response, duplicate delivery, processing lag, wrong-stream ACK,
unavailable replay and reconnect from a retained cursor. For HTTP, test
lost welcome and competing readers; for WebSocket, test a stopped reader
without treating interruption as a request outcome.

Within this baseline, evolve only through explicitly permitted extension
points or negotiated behavior. An unknown offer is not permission to send
a new standard frame. Adding fields to a closed object, renaming a kind,
changing the meaning of an existing ACK or making an optional mechanism
mandatory cannot be assumed compatible. Use a distinct contract version
for incompatible operation semantics; a protocol incompatibility needs a
distinct wire version, not a library version bump.

A new standard mechanism must resolve an interoperability problem that cannot
be addressed with existing operations, resources, events or interactions.
Specify both peers' obligations, compatibility, limits and failure behavior.
A new host strategy alone does not justify a new standard frame.
