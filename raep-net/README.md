# Native RAEP network carrier

`raep-net` supplies a Tokio-backed `NetworkCarrier` for the
executor-independent `raep_client::Client`. Use it rather than embedding a
second frame parser, receipt table or replay tracker in a harness. The
[public walkthrough](https://github.com/JeanVydes/RAEP/tree/main/example/project)
builds and runs independent agent and client processes over both supported
bindings.

## Negotiate and close

Call this helper inside a Tokio runtime with a trusted origin and a bearer
value obtained from your credential store. It returns the server's advertised
frame limit in bytes, not the smaller local limit the carrier may enforce.
Use `endpoint.http_sse().await?` in place of `websocket::<ReferenceDomain>()` for HTTP/SSE.

```rust
use raep_client::Client;
use raep_net::Endpoint;
use raep_reference::ReferenceDomain;
use raep_types::{ClientId, Domain, Negotiate};

async fn frame_limit(origin: &str, bearer: &str) -> Result<u64, Box<dyn std::error::Error>> {
    let endpoint = Endpoint::new(origin, bearer)?;
    let offer = Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: vec![], // Core only
    };
    let mut client = Client::<ReferenceDomain, _>::connect(
        endpoint.websocket::<ReferenceDomain>().await?,
        offer,
        32,
    )
    .await?;
    let limit = client.handshake().hello.limits.max_frame_bytes;
    client.shutdown().await?;
    Ok(limit)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    // A non-loopback plaintext destination must fail before any network I/O.
    let failure = frame_limit("http://example.invalid", "test").await.err();
    assert!(matches!(
        failure.as_ref().and_then(|e| e.downcast_ref::<raep_net::NetworkError>()),
        Some(raep_net::NetworkError::Configuration)
    ));
}
```

The client advertises mechanisms, not permissions. The final argument to
`Client::connect` bounds outstanding requests and unconfirmed deliveries
separately. Configure frame and deadline bounds with `Endpoint::with_limits`.
The doctest checks refusal of plaintext outside loopback. To exercise
successful negotiation, correlated requests and replay on both bindings, run
`cargo test --locked -p raep-example --test walkthrough` from the repository.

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
- Close explicitly with `Client::shutdown`. Dropping the local carrier
  cannot guarantee that the server received the authenticated HTTP release.
  An expired or interrupted cleanup may fail once; retiring the local carrier
  allows another reconnect attempt.
- A client that loses the HTTP Welcome cannot send DELETE without the
  connection ID. The reference server requires first use of the ID with
  the same authenticated principal within 30 seconds or before the original
  credential expires, whichever comes first. The next valid negotiation
  reclaims expired unclaimed slots. This deadline is server policy, not a
  wire constant. After first use, rely on DELETE, finite credentials or the
  host's release policy. Bound connection and attachment capacity separately.

## Continuity

For each `Delivery::Deliver`, apply the observation (including message
assembly) before `Client::confirm_processed`. If recovery requires durable
application state, persist it first. Use `Client::acknowledge_confirmed` to
send the cumulative ACK. Neither step commits an execution effect. Reopen a
carrier and call `Client::reconnect` with the same existing session target;
the client uses its confirmed position, not the last received event. Choose
controller replacement or observation explicitly under the host's grants.
Transport reconnection is not execution cancellation.

On a retention gap, restore a host-authorized projection instead of
guessing the next cursor. The WebSocket peer can send a typed
`control.delivery_interrupted`; a failed SSE GET returns
`NetworkError::Rejected` with its typed protocol error. An HTTP Replay can
race cleanup of the previous GET and return a correlated conflict.
A rejected Replay queues its correlated rejection and blocks SSE until
Replay succeeds or the client reattaches. Retry replay explicitly or
reconnect; do not skip unconfirmed events. SSE requires a session ID
representable as a URL path segment; `.` and `..` are rejected.
