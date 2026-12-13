# Native RAEP network carrier

`raep-net` supplies a Tokio-backed `NetworkCarrier` for the
executor-independent `raep_client::Client`. Use it rather than embedding a
second frame parser, receipt table or replay tracker in a harness. The
[public walkthrough](../example/project/README.md) builds and runs independent
agent and client processes over both supported bindings.

```rust,ignore
let endpoint = raep_net::Endpoint::new("https://agent.example.org", bearer)?;
let carrier = endpoint.websocket().await?; // or endpoint.http_sse().await?
let mut client = raep_client::Client::connect(carrier, offer, 32).await?;
```

`offer` is a `raep_types::Negotiate`; it advertises mechanisms, not permissions.
The final argument bounds outstanding client requests and unconfirmed
deliveries. Configure the carrier's independent frame and deadline bounds
with `Endpoint::with_limits`.

## Endpoint and connection lifetime

- Pin one bare HTTP(S) origin and its bearer. HTTPS uses the system trust
  store through Rustls and validates the peer's hostname. HTTP is only for
  a literal loopback address. The carrier does not follow redirects, copy
  ambient proxy settings or silently downgrade TLS.
- WebSocket sends and receives one typed text frame at a time and supports
  pipelined correlated requests. HTTP keeps one bounded POST reply slot;
  read a correlated reply before sending another command. Successful POST
  controls have no reply. The SSE stream is pulled as the application reads,
  with one physical reader for the attachment.
- For an interactive loop, race `Client::receive_selectable()` against
  local input on the same task. If local input wins while the read is
  pending, drop the read future, finish the write and resume reading.
  Both carriers implement `CancelSafeRead`: a pending WebSocket message
  or control flush, opening HTTP GET, or partial SSE record survives without
  a second reader. Its original deadline still applies. Once the read
  returns a frame, process it; a discarded result is not a cancelled read.
- Cancelling ordinary `Client::receive()` still disconnects the portable
  client. A carrier deadline, terminal I/O error or cancelled write requires
  reconnection. It does not prove an earlier effect failed. Inspect unresolved
  requests and use explicit recovery with host-backed idempotency. Never
  resend commands automatically or race a write against local input.
- Close explicitly with `Client::shutdown`; dropping asynchronously
  closes local resources but cannot guarantee that the server received the
  authenticated HTTP release. An expired or interrupted cleanup may fail
  once; retiring the local carrier allows another reconnect attempt.
  If an HTTP Welcome is lost before the client learned its connection ID,
  it cannot send DELETE. An unclaimed negotiation must present that ID
  with matching authentication within 30 seconds; the next negotiation
  reclaims expired unclaimed slots. After the first authenticated use,
  rely on DELETE, finite credentials or the host's release policy. Keep
  server-side connection and attachment capacity bounded.

## Continuity

Apply each observation (including message assembly) before
`Client::confirm_processed`, then use `Client::acknowledge_confirmed`. Reopen a
carrier and call `Client::reconnect` with the same existing session target;
the client uses its confirmed position, not the last received event. Choose
controller replacement or observation explicitly under the host's grants.
Transport reconnection is not execution cancellation.

On a retention gap, restore a host-authorized projection instead of
guessing the next cursor. The WebSocket peer can send a typed
`control.delivery_interrupted`; a failed SSE GET returns
`NetworkError::Rejected` with its typed protocol error. An HTTP Replay can
race cleanup of the previous GET and return a correlated conflict. Retry
explicitly or reconnect; the carrier will not advance past unconfirmed
events. SSE requires a session ID representable as a URL path segment;
`.` and `..` are rejected.
