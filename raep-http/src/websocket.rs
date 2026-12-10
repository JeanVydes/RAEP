#![warn(missing_docs)]

//! WebSocket carrier.
//!
//! The carrier owns connection mechanics: subprotocol negotiation, text-only
//! framing, ping/pong, the negotiated frame bound and disconnect cleanup. It
//! does not own protocol admission or runtime execution.

use crate::auth::Authorizer;
use crate::router::WEBSOCKET_PROTOCOL;
use crate::state::SharedState;
use axum::{
    extract::{
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use std::sync::Arc;

/// Negotiates the RAEP subprotocol and upgrades the connection.
pub async fn upgrade<A>(
    State(state): State<Arc<SharedState<A>>>,
    mut upgrade: WebSocketUpgrade,
) -> Response
where
    A: Authorizer + Clone + Send + Sync + 'static,
{
    let offered = upgrade
        .requested_protocols()
        .any(|protocol| protocol == HeaderValue::from_static(WEBSOCKET_PROTOCOL));
    if !offered {
        return (
            StatusCode::BAD_REQUEST,
            "Sec-WebSocket-Protocol raep.v1 is required",
        )
            .into_response();
    }
    let max_frame_bytes = state.server().max_frame_bytes();
    upgrade = upgrade
        .protocols([WEBSOCKET_PROTOCOL])
        .max_frame_size(max_frame_bytes);
    upgrade
        .on_upgrade(move |socket| connection(state, socket))
        .into_response()
}

async fn connection<A>(state: Arc<SharedState<A>>, mut socket: WebSocket)
where
    A: Authorizer + Clone + Send + Sync + 'static,
{
    let hello = state.server().hello(0).ok();
    let Some(hello) = hello else {
        return;
    };
    let Ok(text) = serde_json::to_string(&hello) else {
        return;
    };
    if socket.send(Message::Text(text.into())).await.is_err() {
        return;
    }
    while let Some(Ok(message)) = socket.recv().await {
        match message {
            Message::Text(text) => {
                let decoded =
                    serde_json::from_str::<raep_types::Envelope<serde_json::Value>>(&text);
                let Ok(frame) = decoded else {
                    let error = error_frame("the frame is not a RAEP envelope");
                    let Ok(text) = serde_json::to_string(&error) else {
                        return;
                    };
                    if socket.send(Message::Text(text.into())).await.is_err() {
                        return;
                    }
                    continue;
                };
                // The mutex is held only while protocol state changes.
                let published = {
                    let mut server = state.server();
                    let tracked = server.session(&frame.session_id).is_ok();
                    if tracked {
                        server.hello(0).ok()
                    } else {
                        None
                    }
                };
                if let Some(event) = published {
                    state.publish(event);
                }
            }
            Message::Binary(_) => {
                let _ = socket
                    .send(Message::Close(Some(CloseFrame {
                        code: 1003,
                        reason: "RAEP requires text JSON frames".into(),
                    })))
                    .await;
                return;
            }
            Message::Ping(payload) => {
                if socket.send(Message::Pong(payload)).await.is_err() {
                    return;
                }
            }
            Message::Pong(_) => {}
            Message::Close(_) => return,
        }
    }
}

fn error_frame(message: &str) -> raep_types::Envelope<serde_json::Value> {
    raep_types::Envelope::new(
        raep_types::FrameType::Standard(raep_types::StandardFrameType::Error),
        serde_json::json!({"code": "INVALID_FRAME", "message": message, "retryable": false}),
        0,
    )
}
