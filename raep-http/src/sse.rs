#![warn(missing_docs)]

//! Server-Sent Events carrier.
//!
//! The stream carries the same envelopes, in the same order, as the WebSocket
//! binding. It owns SSE framing (`id`, `event`, `data`, keepalive) and nothing
//! else: a stream disconnect does not cancel runtime work.
//!
//! Opening the stream authenticates the caller and attaches an observer (or a
//! controller) to the session. `Last-Event-ID` resumes from replay. A gap is
//! never papered over: the stream emits one explicit `REPLAY_UNAVAILABLE`
//! event and then continues from the live tail, so a client always knows
//! whether it lost events.

use crate::commands::{directory_session, identity_now};
use crate::state::SharedState;
use axum::{
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
};
use futures_util::StreamExt;
use raep_server::attachments::AttachmentId;
use raep_server::dispatch::{Authenticated, Request};
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType};
use serde_json::Value;
use std::convert::Infallible;
use std::sync::Arc;
use tokio::sync::broadcast;

/// Maximum events buffered before an SSE consumer is told it lagged.
pub const STREAM_BACKLOG: usize = 1024;

/// Opens the event stream for a session and resumes from `Last-Event-ID`.
pub async fn events<A, U>(
    State(state): State<Arc<SharedState<A, U>>>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
) -> Response
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    let last_seen = match headers.get("last-event-id").map(|value| value.to_str()) {
        None => 0,
        Some(Ok(value)) => match value.parse::<u64>() {
            Ok(sequence) => sequence,
            Err(_) => {
                return (
                    StatusCode::BAD_REQUEST,
                    axum::Json(serde_json::json!({"error": {"code": "INVALID_FRAME", "message": "Last-Event-ID must be a sequence number"}})),
                )
                    .into_response()
            }
        },
        Some(Err(_)) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(serde_json::json!({"error": {"code": "INVALID_FRAME", "message": "Last-Event-ID is not valid UTF-8"}})),
            )
                .into_response()
        }
    };
    let identity = match state
        .authenticate_header(
        headers
            .get("authorization")
            .and_then(|value| value.to_str().ok()),
        )
        .await
    {
        Ok(identity) => identity,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                axum::Json(serde_json::json!({"error": {"code": "UNAUTHENTICATED", "message": "authentication is required"}})),
            )
                .into_response()
        }
    };
    let now = identity_now();
    if identity.is_expired(now) {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(serde_json::json!({"error": {"code": "UNAUTHENTICATED", "message": "the credential expired"}})),
        )
            .into_response();
    }
    match state
        .authorizer()
        .authorize(
            &identity.subject(),
            &raep_domain::Scope::new(format!("session.observe@{session_id}"))
                .unwrap_or_else(|_| raep_domain::Scope::new("invalid").expect("bounded literal")),
        )
        .await
    {
        Ok(raep_ports::Authorization::Allowed) => {}
        Ok(raep_ports::Authorization::Denied { reason }) => {
            return (
                StatusCode::FORBIDDEN,
                axum::Json(serde_json::json!({"error": {"code": "FORBIDDEN", "message": reason}})),
            )
                .into_response();
        }
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(serde_json::json!({"error": {"code": "UNAVAILABLE", "message": "the policy could not be evaluated"}})),
            )
                .into_response();
        }
    }

    // Attach this stream as a consumer so its acknowledgements are tracked.
    let attachment_id = AttachmentId::new(format!("sse-{}", raep_types::FrameId::generate())).ok();
    let caller = Authenticated {
        principal: identity.principal().clone(),
        expires_at_millis: identity.expires_at_millis(),
    };
    let attach_frame = {
        let mut frame = Envelope::new(
            FrameType::Standard(StandardFrameType::SessionAttach),
            serde_json::json!({"agent_id": "stream", "mode": "observer"}),
            now,
        );
        frame.session_id = session_id.clone();
        frame
    };
    let server_operations = state.server().operations().clone();
    {
        let mut handle = match directory_session(&state, &session_id) {
            Ok(handle) => handle,
            Err(error) => return crate::commands::server_error_response(&error),
        };
        if let Err(error) = handle
            .dispatch::<raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent>(
                &server_operations,
                Request {
                    frame: &attach_frame,
                    caller: &caller,
                    attachment: attachment_id.as_ref(),
                    mode: Some(AttachMode::Observer),
                    now_millis: now,
                },
                None,
            )
            .await
        {
            return crate::commands::server_error_response(&error);
        }
    }

    let receiver = state.subscribe();
    // Capture the high-water mark and the replay together under one session
    // lock, so no event can fall between replay and live.
    let (hello, replay, high_water) = {
        let server = state.server();
        let handle = server.session(&session_id).ok();
        let hello = server.hello(now).ok();
        match handle {
            Some(handle) => {
                let session = handle.lock();
                let high_water = session.delivery().high_water();
                let replay = session.delivery().replay_after(last_seen).ok();
                (hello, replay, high_water)
            }
            None => (hello, None, 0),
        }
    };
    let mut frames: Vec<Envelope<Value>> = hello.into_iter().collect();
    match replay {
        Some(events) => frames.extend(
            events
                .into_iter()
                .filter(|event| event.seq.unwrap_or(0) > last_seen),
        ),
        None => frames.push(truncated_frame()),
    }
    let initial = futures_util::stream::iter(
        frames
            .into_iter()
            .map(|frame| Ok::<_, Infallible>(sse_event(frame))),
    );
    let live = futures_util::stream::unfold(
        (receiver, session_id.clone(), high_water, attachment_id),
        |(mut receiver, session, mut seen, attachment)| async move {
            loop {
                match receiver.recv().await {
                    Ok(frame) if frame.session_id == session => {
                        if let Some(sequence) = frame.seq {
                            if sequence <= seen {
                                continue;
                            }
                            seen = sequence;
                        }
                        return Some((
                            Ok::<_, Infallible>(sse_event(frame)),
                            (receiver, session, seen, attachment),
                        ));
                    }
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        return Some((
                            Ok(sse_event(truncated_frame())),
                            (receiver, session, seen, attachment),
                        ));
                    }
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        },
    );
    let mut response = Sse::new(initial.chain(live))
        .keep_alive(KeepAlive::default())
        .into_response();
    response
        .headers_mut()
        .insert("cache-control", HeaderValue::from_static("no-cache"));
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    response
}

fn truncated_frame() -> Envelope<Value> {
    Envelope::new(
        FrameType::Standard(StandardFrameType::Error),
        serde_json::json!({
            "code": "REPLAY_UNAVAILABLE",
            "message": "the replay window no longer holds the requested events; rebuild from SESSION_STATE",
            "retryable": false,
        }),
        0,
    )
}

/// Converts one envelope into one SSE event.
pub fn sse_event(frame: Envelope<Value>) -> Event {
    let sequence = frame.seq;
    let event = serde_json::to_value(&frame.kind)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| "message".to_owned());
    let event = Event::default()
        .event(event)
        .json_data(frame)
        .unwrap_or_else(|_| Event::default().event("ERROR").data("{}"));
    match sequence {
        Some(sequence) => event.id(sequence.to_string()),
        None => event,
    }
}
