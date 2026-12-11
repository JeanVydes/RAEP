#![warn(missing_docs)]

//! WebSocket carrier.
//!
//! The carrier owns connection mechanics: subprotocol negotiation, text-only
//! framing, ping/pong, the negotiated frame bound and disconnect cleanup. Each
//! inbound frame is executed by the protocol server's single dispatch path;
//! the carrier never decides protocol semantics and never fabricates an
//! acceptance.

use crate::auth::Identity;
use crate::commands::{directory_session, identity_now, server_error_response};
use crate::router::WEBSOCKET_PROTOCOL;
use crate::state::SharedState;
use axum::{
    extract::{
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use raep_server::attachments::AttachmentId;
use raep_server::dispatch::{Authenticated, Outcome, Request};
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType};
use serde_json::Value;
use std::sync::Arc;

/// Negotiates authentication, the RAEP subprotocol, and upgrades.
pub async fn upgrade<A, U>(
    State(state): State<Arc<SharedState<A, U>>>,
    headers: HeaderMap,
    mut upgrade: WebSocketUpgrade,
) -> Response
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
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
    let identity = match state
        .authenticate_header(
            headers
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
        )
        .await
    {
        Ok(identity) => identity,
        Err(_) => return (StatusCode::UNAUTHORIZED, "authentication is required").into_response(),
    };
    if identity.is_expired(identity_now()) {
        return (StatusCode::UNAUTHORIZED, "the credential expired").into_response();
    }
    let max_frame_bytes = state.server().max_frame_bytes();
    upgrade = upgrade
        .protocols([WEBSOCKET_PROTOCOL])
        .max_frame_size(max_frame_bytes);
    upgrade
        .on_upgrade(move |socket| connection(state, socket, identity))
        .into_response()
}

async fn connection<A, U>(state: Arc<SharedState<A, U>>, mut socket: WebSocket, identity: Identity)
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    let hello = state.server().hello(identity_now()).ok();
    let Some(hello) = hello else {
        return;
    };
    if send_frame(&mut socket, &hello).await.is_err() {
        return;
    }
    let caller = Authenticated {
        principal: identity.principal().clone(),
        expires_at_millis: identity.expires_at_millis(),
    };
    // One attachment per connection, established by SESSION_ATTACH.
    let mut attachment: Option<AttachmentId> = None;
    let mut mode: Option<AttachMode> = None;
    let mut attached_session: Option<String> = None;
    while let Some(Ok(message)) = socket.recv().await {
        match message {
            Message::Text(text) => {
                let Ok(frame) = serde_json::from_str::<Envelope<Value>>(&text) else {
                    if send_frame(
                        &mut socket,
                        &error_frame("INVALID_FRAME", "the frame is not a RAEP envelope", false),
                    )
                    .await
                    .is_err()
                    {
                        return;
                    }
                    continue;
                };
                let now = identity_now();
                if identity.is_expired(now) {
                    let _ = socket
                        .send(Message::Close(Some(CloseFrame {
                            code: 4001,
                            reason: "the credential expired".into(),
                        })))
                        .await;
                    return;
                }
                let resource = frame.session_id.clone();
                let operation = operation_name(&frame);
                if !resource.is_empty() && !attachment.is_some() {
                    match state
                        .authorizer()
                        .authorize(
                            &identity.subject(),
                            &raep_domain::Scope::new(format!("{operation}@{resource}"))
                                .map_err(|_| {
                                    raep_server::ServerError::InvalidFrame(
                                        "invalid scope".to_owned(),
                                    )
                                })
                                .unwrap_or_else(|_| {
                                    raep_domain::Scope::new("invalid").expect("bounded literal")
                                }),
                        )
                        .await
                    {
                        Ok(raep_ports::Authorization::Allowed) => {}
                        Ok(raep_ports::Authorization::Denied { reason }) => {
                            if send_frame(&mut socket, &error_frame("FORBIDDEN", &reason, false))
                                .await
                                .is_err()
                            {
                                return;
                            }
                            continue;
                        }
                        Err(_) => {
                            if send_frame(
                                &mut socket,
                                &error_frame(
                                    "UNAVAILABLE",
                                    "the policy could not be evaluated",
                                    true,
                                ),
                            )
                            .await
                            .is_err()
                            {
                                return;
                            }
                            continue;
                        }
                    }
                }
                let server_operations = state.server().operations().clone();
                let result = match directory_session(&state, &frame.session_id) {
                    Ok(mut handle) => {
                        handle
                            .dispatch::<raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent>(
                                &server_operations,
                                Request {
                                    frame: &frame,
                                    caller: &caller,
                                    attachment: attachment.as_ref(),
                                    mode: mode.clone(),
                                    now_millis: now,
                                },
                                None,
                            )
                            .await
                    }
                    Err(error) => Err(error),
                };
                match result {
                    Ok(Outcome::Accepted { last_seq }) => {
                        if matches!(
                            frame.kind,
                            FrameType::Standard(StandardFrameType::SessionAttach)
                        ) {
                            attachment = AttachmentId::new(frame.id.as_str()).ok();
                            mode = Some(attach_mode(&frame));
                            attached_session = Some(frame.session_id.clone());
                        }
                        let answer = answer_frame(
                            &frame,
                            FrameType::Standard(StandardFrameType::SessionAttached),
                            serde_json::json!({"created": false, "mode": mode.clone(), "last_seq": last_seq}),
                        );
                        if send_frame(&mut socket, &answer).await.is_err() {
                            return;
                        }
                    }
                    Ok(Outcome::Executed { outcome }) => {
                        let answer = answer_frame(
                            &frame,
                            FrameType::Standard(StandardFrameType::UserInputAccepted),
                            outcome,
                        );
                        if send_frame(&mut socket, &answer).await.is_err() {
                            return;
                        }
                    }
                    Ok(Outcome::InFlight) => {
                        if send_frame(
                            &mut socket,
                            &error_frame("SESSION_BUSY", "the operation is still running", true),
                        )
                        .await
                        .is_err()
                        {
                            return;
                        }
                    }
                    Ok(Outcome::Replayed { outcome }) => {
                        let answer = answer_frame(
                            &frame,
                            FrameType::Standard(StandardFrameType::Error),
                            outcome.unwrap_or(Value::Null),
                        );
                        if send_frame(&mut socket, &answer).await.is_err() {
                            return;
                        }
                    }
                    Ok(Outcome::Indeterminate) => {
                        if send_frame(
                            &mut socket,
                            &error_frame(
                                "IDEMPOTENCY_CONFLICT",
                                "the operation's outcome is indeterminate; do not repeat it",
                                false,
                            ),
                        )
                        .await
                        .is_err()
                        {
                            return;
                        }
                    }
                    Err(error) => {
                        let response = server_error_response(&error);
                        let body = answer_frame(
                            &frame,
                            FrameType::Standard(StandardFrameType::Error),
                            serde_json::json!({
                                "code": error.wire_code(),
                                "message": error.to_string(),
                                "retryable": error.retryable(),
                            }),
                        );
                        let _ = response;
                        if send_frame(&mut socket, &body).await.is_err() {
                            return;
                        }
                    }
                }
            }
            Message::Binary(_) => {
                let _ = socket
                    .send(Message::Close(Some(CloseFrame {
                        code: 4400,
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
            Message::Close(_) => break,
        }
    }
    // Disconnect cleanup: the attachment is removed from its session.
    if let (Some(attachment), Some(session_id)) = (attachment, attached_session) {
        let server = state.server();
        if let Ok(handle) = server.session(&session_id) {
            let mut session = handle.lock();
            session.attachments_mut().detach(&attachment);
        }
    }
}

fn attach_mode(frame: &Envelope<Value>) -> AttachMode {
    match frame.payload.get("mode").and_then(Value::as_str) {
        Some("observer") => AttachMode::Observer,
        _ => AttachMode::Controller,
    }
}

fn operation_name(frame: &Envelope<Value>) -> &str {
    match &frame.kind {
        FrameType::Standard(StandardFrameType::SessionAttach) => "session.attach",
        FrameType::Standard(StandardFrameType::SessionDetach) => "session.detach",
        FrameType::Standard(StandardFrameType::Ack) => "session.ack",
        FrameType::Standard(StandardFrameType::UserInput) => "execution.submit",
        FrameType::Standard(StandardFrameType::CancelTurn) => "execution.cancel",
        FrameType::Standard(StandardFrameType::HistoryGet) => "history.read",
        FrameType::Standard(StandardFrameType::JobGet) => "job.read",
        FrameType::Standard(StandardFrameType::JobList) => "job.list",
        FrameType::Standard(StandardFrameType::CancelJob) => "job.cancel",
        FrameType::Standard(StandardFrameType::SessionConfigure) => "session.configure",
        FrameType::Standard(_) => "unsupported",
        FrameType::Extension(name) => name.as_str(),
    }
}

async fn send_frame(socket: &mut WebSocket, frame: &Envelope<Value>) -> Result<(), ()> {
    let text = serde_json::to_string(frame).map_err(|_| ())?;
    socket
        .send(Message::Text(text.into()))
        .await
        .map_err(|_| ())
}

fn answer_frame(request: &Envelope<Value>, kind: FrameType, payload: Value) -> Envelope<Value> {
    let mut answer = Envelope::new(kind, payload, identity_now());
    answer.session_id = request.session_id.clone();
    answer.reference = Some(request.id.clone());
    answer
}

fn error_frame(code: &str, message: &str, retryable: bool) -> Envelope<Value> {
    Envelope::new(
        FrameType::Standard(StandardFrameType::Error),
        serde_json::json!({"code": code, "message": message, "retryable": retryable}),
        identity_now(),
    )
}
