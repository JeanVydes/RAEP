#![warn(missing_docs)]

//! Server-Sent Events carrier.
//!
//! The stream carries the same envelopes, in the same order, as the
//! WebSocket binding. It owns SSE framing (`id`, `event`, `data`, keepalive)
//! and nothing else: a stream disconnect does not cancel runtime work.

use crate::auth::{Authorizer, Decision, Identity};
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
use raep_types::{Envelope, FrameType, StandardFrameType};
use serde_json::Value;
use std::convert::Infallible;
use std::sync::Arc;
use tokio::sync::broadcast;

/// Maximum events buffered before an SSE consumer is told it lagged.
pub const STREAM_BACKLOG: usize = 1024;

/// Opens the event stream for a session and resumes from `Last-Event-ID`.
pub async fn events<A>(
    State(state): State<Arc<SharedState<A>>>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
) -> Response
where
    A: Authorizer + Clone + Send + Sync + 'static,
{
    let last_seen = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);

    let identity = Identity::new(
        raep_ports::Principal {
            subject: "anonymous".to_owned(),
            tenant: None,
            claims: Value::Null,
        },
        None,
    );
    match state
        .authorizer()
        .authorize(&identity, "observe", &session_id)
    {
        Ok(Decision::Allow) => {}
        Ok(Decision::Deny { reason }) => {
            return (
                StatusCode::FORBIDDEN,
                axum::Json(serde_json::json!({"error": {"code": "FORBIDDEN", "message": reason}})),
            )
                .into_response();
        }
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(serde_json::json!({"error": {"code": "UNAVAILABLE", "message": "policy could not be evaluated"}})),
            )
                .into_response();
        }
    }

    let receiver = state.subscribe();
    let initial = {
        let mut server = state.server();
        let hello = server.hello(0).ok();
        let replay = server
            .session(&session_id)
            .ok()
            .and_then(|delivery| delivery.replay_after(last_seen).ok());
        (hello, replay)
    };
    let (hello, replay) = initial;
    let mut frames: Vec<Envelope<Value>> = hello.into_iter().collect();
    match replay {
        Some(events) => frames.extend(events),
        None => frames.push(truncated_frame()),
    }
    let initial = futures_util::stream::iter(
        frames
            .into_iter()
            .map(|frame| Ok::<_, Infallible>(sse_event(frame))),
    );
    let live = futures_util::stream::unfold(
        (receiver, session_id),
        |(mut receiver, session_id)| async move {
            loop {
                match receiver.recv().await {
                    Ok(frame) if frame.session_id == session_id => {
                        return Some((
                            Ok::<_, Infallible>(sse_event(frame)),
                            (receiver, session_id),
                        ));
                    }
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        return Some((Ok(sse_event(truncated_frame())), (receiver, session_id)));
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
