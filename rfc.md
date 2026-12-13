# RAEP: remote interaction with agents

**Draft, incompatible baseline.** The [wire reference](docs/frame-index.md)
identifies the accepted version, message kinds, optional mechanisms and their
dependencies. The [JSON Schema](schemas.json) defines the complete JSON
representation, including discriminators, field names, encodings, bounds
and nullability. This document defines behavior. All three are normative.
The [examples of accepted and rejected frames](vectors.json) are informative.

A conforming implementation MUST satisfy the requirements below. MUST and
MUST NOT state requirements; SHOULD permits a justified exception; MAY
indicates a choice. A server MUST NOT advertise an unimplemented mechanism.

## 1. Model

A **host** operates one or more agents. Its **runtime** decides what agents
do. A **server** mediates remote interaction; a **client** consumes it. A
**connection** establishes a communication context. A **session** identifies
continued access to an agent independently of any connection. An **attachment**
is an authorized binding to that session. An **execution** is one instance
of work. A session MAY contain concurrent executions. Neither alternating
turns nor a particular host history model are assumed.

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

The version in every header MUST match this baseline. The flat-envelope
draft is incompatible: peers MUST NOT reinterpret its frames or map its roles,
turns or jobs to the new identities. Reject unsupported versions before
admission. There is no implicit downgrade. A routing or package version
cannot override a wire version.

The server offers mechanisms and effective limits in hello. The client
identifies itself and offers its supported mechanisms in negotiate. Welcome
identifies the resulting connection and its operational set. Authentication
is required before access to protected information. Do not treat the server's
initial offer or the client's offer as agreed support.

Start with installed mechanisms enabled by configuration. Intersect with the
peer's recognized offers. Repeatedly remove each entry missing any required
dependency until no entry changes. Match extensions by exact name only.
Ignore a well-formed unknown standard offer; reject invalid names. A client
MUST reject a welcome that expands its offer, includes unrecognized support
or omits a dependency. Both parties enforce the resulting set for the
connection, including checks on nested actions. A new connection negotiates
again. Negotiation is not authorization.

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

Attach explicitly requests creation for an agent or access to an existing
session. The result identifies the granted binding and stream. Reject requests
outside the granted mode. Acquisition requires a vacant controller slot.
Replacement requires renewed control authority and an atomic match against
the expected live attachment. A stale expectation leaves the current controller
unchanged. A successful replacement invalidates the former authority before
allowing control by its successor. Detach releases one binding. Disconnect ends
transport access. Close requests session closure. Cancel requests cessation of
work. None is an implicit substitute for another.

## 5. Framing and forward compatibility

A frame is one UTF-8 JSON object conforming to the linked schema. The header
carries the version, frame identity, signed Unix timestamp in milliseconds and
the metadata for that message family. The timestamp is not a sequence number
or evidence of freshness. Preserve integer precision; do not round through a
floating-point representation. The message discriminator selects exactly one
payload. Decode the complete frame under the effective byte limit before any
effect. Reject an incompatible payload, missing correlation or invalid identity.

A response identifies its originating request. Resolve a pending request
only once and only with a compatible response. A missing or unknown correlation
MUST NOT settle other work. Events carry session and stream position; optional
request correlation does not replace ordering. Requests and controls do not
invent event positions.

Unknown standard requests MUST NOT execute. Unknown responses or controls
cannot advance correlation, negotiation or authority. A client MAY ignore
an unfamiliar explicitly namespaced observation while still processing its
position. If an unknown message prevents safe interpretation of order,
authorization or completion, report a protocol error and suspend the affected
flow; do not acknowledge the unprocessed position or invent a result.

## 6. Messages and streaming

Submit a nonempty ordered collection of content parts with a message ID.
A visible message need not correspond to a provider request. Text, structured
values, resources and extension content are distinct; a structured value is
not an instruction to configure inference. Media resolution requires separate
access checks, media-class validation and size limits. A reference MUST NOT
automatically initiate a network fetch.

For output, open a message within the indicated execution. Add each new part
at the next zero-based index. A text delta names an existing text part and
the exact length already received in UTF-8 bytes. Append only at that offset.
Never coerce nontext parts to text. Close ends assembly. Suppress replayed
positions before assembly. Reject a second opening, noncontiguous index,
wrong offset, delta after close or duplicate close at a fresh position.
On a sequence gap, recover continuity before applying further deltas.
Bound concurrent open messages and assembled bytes independently of frame
size. Release buffers at closure, failure or abandonment.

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
not prove cancellation, failure or rollback.

Activities may overlap without changing lifecycle. A tool observation relates
a request, progress and result by tool identity. Observing a tool does not
authorize executing it. Reasoning is only what the host elects to expose.
Usage measurements can be absent; absence is not zero. None of these
observations requires a separate capability.

## 8. Interactions

Associate each open interaction with its identity, execution, expected reply,
authority and expiry. Recheck all of them at response time. Approval answers
carry a decision, not an execution grant. An input request accepts content;
a client tool result must match its call; an extension answer must match
the challenged name. Reject mismatches without consuming the challenge.
Resolve at most once. Replaying an identical invocation may reproduce its
receipt; a contradictory response cannot replace a resolution. Expiry or
revocation prevents further use. The host decides how to act on the answer.

## 9. Operations

Discover a descriptor before invoking its exact contract on a supported
resource. Honor required mechanisms, scope, invocation mode, side effects and
idempotency. No discovery metadata grants authority. A registration MUST
validate and compile bounded Draft 2020-12 input and output schemas before
exposure. Do not retrieve remote references. Reject invalid schemas without
installing a partially usable descriptor.

Validate authorized arguments before effects. An immediate operation returns
validated output. A prolonged one starts an ordinary execution: observe it,
cancel it and recover it through the same mechanisms as submitted work.
Publish exactly one validated output against the exact contract and execution
before successful settlement. An output alone does not settle the execution.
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

## 11. Delivery

Order is per stream, not global. One sequencing authority assigns contiguous
positions with checked increments. Never wrap or saturate a sequence.
Stop publication on exhaustion. Suppress already applied positions. A later
position beyond a missing predecessor signals a gap, not permission to skip it.

For every delivery, including replay, first require current authority to
observe the session. Loss of session access stops delivery. Within that
authorized stream, project each position for the current recipient. Check
the negotiated mechanism, binding mode and resource permission before
disclosing restricted observations. A client-tool challenge requires a
controller with client tools and permission to interact. An extension
challenge requires the negotiated extension and permission to interact.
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

A cumulative ACK confirms contiguous receipt on the named stream, not execution,
application of an effect or persistence by the client. Accept ACKs only for
the authorized attachment and positions delivered to it. A duplicate must not
advance retention. Reject malformed cursors, future positions, different
streams and incompatible continuity without releasing unseen data.

Reconnect by authenticating, negotiating and attaching again. Replay starts
strictly after the supplied position, or at origin when absent. If retention
no longer covers the requested suffix, explicitly signal a gap. An authorized
gap report identifies the actual stream, earliest retained position (absent
for an empty buffer) and high-water mark (absent before first emission).
Neither is a replacement cursor. Reject an invalid control with a negative
response correlated to the control frame ID. Obtain an
authorized current projection or start a new stream rather than fabricating
lost observations. A replay log is not the host's conversational history.
Connection-local controls are not replayable session events.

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
- Incremental input uses a message identity and contiguous part indices.
  Admit work only on explicit finish. Abort discards the pending input.
- Content transfer uses byte offsets. Check each fragment and total size;
  reject gaps, overlap or continuation after finish or abort. Transfer is not
  permission to consume a resource.
- A semantic view is a bounded, versioned projection. Its negotiated query
  returns a correlated response rather than inventing a stream position.
  Published view updates are sequenced events. Discard stale revisions
  and validate bounds before rendering. Actions refer to
  registered contracts and actual resources. Check them like ordinary
  invocations. Ignoring a view must not prevent using the operation catalog.

## 14. Bindings

WebSocket and HTTP with server-sent events are transport bindings. Neither
belongs in the negotiated mechanism set. Use one reader per connection,
bounded writers and explicit shutdown. Transport loss does not alter the last
processed cursor. Transport keepalives do not acknowledge positions. An HTTP
status or successful socket write alone cannot confirm a semantic effect.

### WebSocket

Upgrade at `/raep/v2/ws` with subprotocol `raep.v2`. Require successful
subprotocol selection. Exchange one JSON frame per text message. The server
sends hello, the client replies with negotiate, and the server sends welcome.
Do not admit application work before welcome. A successful ACK does not produce
a semantic response. Replay pauses the socket's own read from that
attachment during admission. Reject a second simultaneous replay for the
same attachment as a conflict. Socket closure releases the connection
context. Renew credentials by reconnecting, not by sending a refresh frame.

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

A successful POST of an ACK or replay returns 204. A POST of replay cannot
replace an active WebSocket or SSE reader on that attachment: return 409
with a correlated conflict rejection instead. ACK remains available during
delivery. To move an SSE cursor, close the stream and either POST replay
before reopening or reopen with `Last-Event-ID`. That header is a canonical
positive decimal sequence (no sign or leading zeroes) on the binding's
current stream. Treat it as replay strictly after that position, never as
authority or acknowledgement.

On an already open SSE response, a delivery failure ends the stream.
SSE does not inject a WebSocket control into the sequence of events. A
client must reauthorize and resume from its confirmed position; a rejected
resume reports a typed error before a new stream opens.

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
Never treat a timeout alone as proof of nonexecution.

## 16. Conformance and evolution

Validate the schema and both polarities of the vector corpus. Then exercise
real peers through discovery, attachment, work, observations, cancellation,
reconnect, replay and unknown extensions. Test negative authority decisions
and conflicting retries. Each negotiated mechanism requires operational
evidence. A durable implementation additionally needs restart and fencing
tests, not just a volatile journal.

A new standard mechanism must resolve an interoperability problem that cannot
be addressed with existing operations, resources, events or interactions.
Specify both peers' obligations, compatibility, limits and failure behavior.
A new host strategy alone does not justify a new standard frame.
