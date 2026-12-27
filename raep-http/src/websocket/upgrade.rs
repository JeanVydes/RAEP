//! Physical socket setup and the initial negotiation deadline.
use super::*;
use futures_util::SinkExt;
const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(10);
/// Validates the subprotocol and authenticates before accepting a physical socket.
pub async fn upgrade<D: Domain, A, U>(
    State(state): State<Shared<D, A, U>>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response
where
    A: Authorizer<D::Resource> + Send + Sync + 'static,
    U: Authenticator + Send + Sync + 'static,
{
    if !upgrade
        .requested_protocols()
        .any(|p| p.as_bytes() == WEBSOCKET_PROTOCOL.as_bytes())
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let (identity, cookie_key) = match state.authenticate_with_session(&headers).await {
        Ok(v) => v,
        Err(e) => return error(e),
    };
    upgrade
        .protocols([WEBSOCKET_PROTOCOL])
        .max_frame_size(state.frame_bytes)
        .max_message_size(state.frame_bytes)
        .on_upgrade(move |socket| connection(state, socket, identity, cookie_key))
        .into_response()
}

async fn connection<D: Domain, A, U>(
    state: Shared<D, A, U>,
    mut socket: WebSocket,
    identity: Authentication,
    cookie_key: Option<crate::cookie_auth::SessionKey>,
) where
    A: Authorizer<D::Resource> + Send + Sync + 'static,
    U: Authenticator + Send + Sync + 'static,
{
    if send(
        &state,
        &mut socket,
        &Frame::Control(state.server.hello(now())),
    )
    .await
    .is_err()
    {
        return;
    }
    let Ok(Ok(Frame::Control(frame))) =
        timeout(HANDSHAKE_DEADLINE, receive(&state, &mut socket)).await
    else {
        return;
    };
    let id = frame.header.id.clone();
    let (context, welcome) = match state.negotiate(identity, frame) {
        Ok(result) => result,
        Err(e) => {
            let _ = send(&state, &mut socket, &reject(id, e)).await;
            return;
        }
    };
    let mut owner = Owner {
        state,
        context,
        cookie_key,
        readers: BTreeMap::new(),
        events: JoinSet::new(),
        commands: JoinSet::new(),
        tail: None,
    };
    if send(&owner.state, &mut socket, &welcome).await.is_err() {
        return;
    }
    let _ = owner.drive(&mut socket).await;
    // Receiving a close queues the peer acknowledgement. Flush it outside
    // the cancellable receive branch, without extending connection authority.
    drop(owner);
    let _ = timeout(WRITE_DEADLINE, socket.flush()).await;
}
