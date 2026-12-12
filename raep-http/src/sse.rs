#![warn(missing_docs)]

//! Session-scoped Server-Sent Events delivery.
//!
//! Replay and live delivery read the same ordered per-session journal. A
//! discontinuity emits one `REPLAY_UNAVAILABLE` event and terminates the
//! stream; resuming requires a new request with a cursor established from
//! application state. Dropping the response body releases its attachment and
//! replay consumer.

use crate::commands::{directory_session, identity_now};
use crate::state::{SharedState, MAX_REPLAY_BATCH_BYTES};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
};
use raep_server::{
    attachments::AttachmentId,
    dispatch::{Authenticated, Outcome, Request},
    SessionHandle,
};
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType};
use serde_json::Value;
use std::{collections::VecDeque, convert::Infallible, sync::Arc, time::Duration};
use tokio::time::Instant;

const AUTHORIZATION_RECHECK: Duration = Duration::from_secs(15);
const AUTHORIZATION_TIMEOUT: Duration = Duration::from_secs(5);
const SSE_EVENT_BATCH_ITEMS: usize = 32;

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
            Err(_) => return bad_cursor("Last-Event-ID must be a sequence number"),
        },
        Some(Err(_)) => return bad_cursor("Last-Event-ID is not valid UTF-8"),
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
    if raep_domain::EntityId::new(session_id.clone()).is_err() {
        return bad_cursor("invalid session identifier");
    }
    let scope = match crate::commands::operation_scope("session.observe", &session_id) {
        Some(scope) => scope,
        None => return bad_cursor("invalid session identifier"),
    };
    if let Err(response) =
        crate::commands::authorize_operation(&state, &identity, "session.observe", &session_id)
            .await
    {
        return *response;
    }

    let attachment_id = match AttachmentId::new(format!("sse-{}", raep_types::FrameId::generate())) {
        Ok(id) => id,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                axum::Json(serde_json::json!({"error": {"code": "INTERNAL", "message": "could not allocate a stream attachment"}})),
            )
                .into_response()
        }
    };
    let caller = Authenticated {
        principal: identity.principal().clone(),
        expires_at_millis: identity.expires_at_millis(),
    };
    let mut attach_frame = Envelope::new(
        FrameType::Standard(StandardFrameType::SessionAttach),
        serde_json::json!({"agent_id": "stream", "mode": "observer", "resume_from_seq": last_seen}),
        now,
    );
    attach_frame.session_id = session_id.clone();
    let handle = match directory_session(&state, &session_id).await {
        Ok(handle) => handle,
        Err(error) => return crate::commands::server_error_response(&error),
    };
    let mut dispatch_handle = handle.clone();
    let attached = state
        .server()
        .dispatch(
            &mut dispatch_handle,
            Request {
                frame: &attach_frame,
                caller: &caller,
                attachment: Some(&attachment_id),
                attachment_generation: None,
                mode: Some(AttachMode::Observer),
                now_millis: now,
            },
            None,
        )
        .await;
    let generation = match attached {
        Ok(Outcome::Attached { generation, .. }) => generation,
        Ok(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                axum::Json(serde_json::json!({"error": {"code": "INTERNAL", "message": "the dispatcher returned no attachment"}})),
            )
                .into_response()
        }
        Err(error) => return crate::commands::server_error_response(&error),
    };
    let subscription = SubscriptionGuard {
        session: handle.clone(),
        attachment: attachment_id.clone(),
        generation,
    };

    let replay = match handle.events_after(
        last_seen,
        state.event_batch_limit().min(SSE_EVENT_BATCH_ITEMS),
        MAX_REPLAY_BATCH_BYTES,
    ) {
        Ok(events) => events,
        Err(raep_core::DeliveryError::CursorInFuture { .. }) => {
            return bad_cursor("Last-Event-ID is ahead of this session's event stream")
        }
        Err(raep_core::DeliveryError::ReplayTruncated { .. }) => {
            vec![recovery_required(&session_id)]
        }
        Err(_) => return bad_cursor("Last-Event-ID cannot be replayed"),
    };
    let truncated = replay.first().is_some_and(|frame| {
        frame.seq.is_none() && error_code(frame) == Some("REPLAY_UNAVAILABLE")
    });
    let mut pending = VecDeque::new();
    if let Ok(hello) = state.server().hello(now) {
        pending.push_back(hello);
    }
    pending.extend(replay);
    let expires_at = identity.expires_at_millis().map(|expires| {
        let remaining = expires.saturating_sub(identity_now()).max(0) as u64;
        Instant::now() + Duration::from_millis(remaining)
    });
    let stream_state = StreamState {
        state,
        identity,
        scope,
        session_id,
        handle,
        attachment_id: attachment_id.clone(),
        attachment_generation: generation,
        seen: last_seen,
        pending,
        _subscription: subscription,
        terminal: truncated,
        next_authorization_check: Instant::now() + AUTHORIZATION_RECHECK,
        expires_at,
    };
    let stream = futures_util::stream::unfold(stream_state, |mut current| async move {
        loop {
            if !current.terminal
                && (current.identity.is_expired(identity_now())
                    || Instant::now() >= current.next_authorization_check)
            {
                current.next_authorization_check = Instant::now() + AUTHORIZATION_RECHECK;
                if let Some(error) = revalidate(&current).await {
                    current.pending.clear();
                    current.pending.push_back(error);
                    current.terminal = true;
                }
            }
            if let Some(frame) = current.pending.pop_front() {
                if let Some(sequence) = frame.seq {
                    current.seen = sequence;
                }
                return Some((Ok::<_, Infallible>(sse_event(frame)), current));
            }
            if current.terminal {
                return None;
            }

            let next = current.handle.wait_for_events_after(
                current.seen,
                current.state.event_batch_limit().min(SSE_EVENT_BATCH_ITEMS),
                MAX_REPLAY_BATCH_BYTES,
            );
            tokio::pin!(next);
            tokio::select! {
                result = &mut next => match result {
                    Ok(events) => current.pending.extend(events),
                    Err(_) => {
                        current.pending.push_back(recovery_required(&current.session_id));
                        current.terminal = true;
                    }
                },
                _ = tokio::time::sleep_until(current.next_authorization_check) => {
                    current.next_authorization_check = Instant::now() + AUTHORIZATION_RECHECK;
                    if let Some(error) = revalidate(&current).await {
                        current.pending.clear();
                        current.pending.push_back(error);
                        current.terminal = true;
                    }
                },
                _ = expiry_sleep(current.expires_at) => {
                    current.pending.clear();
                    current.pending.push_back(error_frame(&current.session_id, "UNAUTHENTICATED", "the credential expired"));
                    current.terminal = true;
                },
            }
        }
    });
    let mut response = Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response();
    response
        .headers_mut()
        .insert("cache-control", HeaderValue::from_static("no-cache"));
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    if let Ok(value) = HeaderValue::from_str(attachment_id.as_str()) {
        response.headers_mut().insert("x-raep-attachment-id", value);
    }
    if let Ok(value) = HeaderValue::from_str(&generation.to_string()) {
        response
            .headers_mut()
            .insert("x-raep-attachment-generation", value);
    }
    response
}

struct StreamState<A, U> {
    state: Arc<SharedState<A, U>>,
    identity: crate::auth::Identity,
    scope: raep_domain::Scope,
    session_id: String,
    handle: SessionHandle,
    attachment_id: AttachmentId,
    attachment_generation: u64,
    seen: u64,
    pending: VecDeque<Envelope<Value>>,
    _subscription: SubscriptionGuard,
    terminal: bool,
    next_authorization_check: Instant,
    expires_at: Option<Instant>,
}

async fn revalidate<A, U>(current: &StreamState<A, U>) -> Option<Envelope<Value>>
where
    A: raep_ports::Authorizer,
    U: raep_ports::Authenticator,
{
    if current.identity.is_expired(identity_now()) {
        return Some(error_frame(
            &current.session_id,
            "UNAUTHENTICATED",
            "the credential expired",
        ));
    }
    let attachment_is_current = current.handle.lock().attachments().generation_for(
        &current.attachment_id,
        &current.identity.subject(),
        &AttachMode::Observer,
    ) == Some(current.attachment_generation);
    if !attachment_is_current {
        return Some(error_frame(
            &current.session_id,
            "FORBIDDEN",
            "the attachment generation was revoked",
        ));
    }
    let authorization = tokio::time::timeout(
        AUTHORIZATION_TIMEOUT,
        current
            .state
            .authorizer()
            .authorize(&current.identity.subject(), &current.scope),
    )
    .await;
    if current.identity.is_expired(identity_now()) {
        return Some(error_frame(
            &current.session_id,
            "UNAUTHENTICATED",
            "the credential expired",
        ));
    }
    match authorization {
        Ok(Ok(raep_ports::Authorization::Allowed)) => None,
        Ok(Ok(raep_ports::Authorization::Denied { reason })) => {
            Some(error_frame(&current.session_id, "FORBIDDEN", &reason))
        }
        Ok(Err(_)) | Err(_) => Some(error_frame(
            &current.session_id,
            "UNAVAILABLE",
            "the policy could not be evaluated",
        )),
    }
}

struct SubscriptionGuard {
    session: SessionHandle,
    attachment: AttachmentId,
    generation: u64,
}

impl Drop for SubscriptionGuard {
    fn drop(&mut self) {
        let mut session = self.session.lock();
        if session
            .attachments_mut()
            .detach_generation(&self.attachment, self.generation)
        {
            session
                .delivery_mut()
                .unregister_consumer(self.attachment.as_str());
        }
    }
}

async fn expiry_sleep(expires_at: Option<Instant>) {
    match expires_at {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending::<()>().await,
    }
}

fn bad_cursor(message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        axum::Json(serde_json::json!({"error": {"code": "INVALID_FRAME", "message": message}})),
    )
        .into_response()
}

fn recovery_required(session_id: &str) -> Envelope<Value> {
    error_frame(
        session_id,
        "REPLAY_UNAVAILABLE",
        "the replay window no longer holds the requested events; rebuild from SESSION_STATE before reconnecting",
    )
}

fn error_frame(session_id: &str, code: &str, message: &str) -> Envelope<Value> {
    let mut frame = Envelope::new(
        FrameType::Standard(StandardFrameType::Error),
        serde_json::json!({
            "code": code,
            "message": message,
            "retryable": false,
        }),
        identity_now(),
    );
    frame.session_id = session_id.to_owned();
    frame
}

fn error_code(frame: &Envelope<Value>) -> Option<&str> {
    (frame.kind == FrameType::Standard(StandardFrameType::Error))
        .then(|| frame.payload.get("code").and_then(Value::as_str))
        .flatten()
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
