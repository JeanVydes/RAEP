#![warn(missing_docs)]

//! WebSocket carrier.
//!
//! The carrier owns connection mechanics: subprotocol negotiation, bounded
//! text framing, ping/pong, authorization rechecks, replay, ordered live
//! delivery, backpressure and attachment cleanup. Commands and observations
//! use the protocol server's canonical dispatch and per-session journal.

use crate::auth::Identity;
use crate::commands::{
    identity_now, operation_authorization_resource, operation_name, operation_scope,
    request_session,
};
use crate::router::WEBSOCKET_PROTOCOL;
use crate::state::{SharedState, MAX_REPLAY_BATCH_BYTES};
use axum::{
    extract::{
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use futures_util::{SinkExt, StreamExt};
use raep_server::{
    attachments::AttachmentId,
    dispatch::{Authenticated, Outcome, Request},
    SessionHandle,
};
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType};
use serde_json::Value;
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::{sync::mpsc, task::JoinHandle, time::Instant};

const OUTBOUND_CAPACITY: usize = 32;
const AUTHORIZATION_RECHECK: Duration = Duration::from_secs(15);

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
        .max_frame_size(max_frame_bytes)
        .max_message_size(max_frame_bytes);
    upgrade
        .on_upgrade(move |socket| connection(state, socket, identity))
        .into_response()
}

async fn connection<A, U>(state: Arc<SharedState<A, U>>, socket: WebSocket, identity: Identity)
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    let (mut sink, mut source) = socket.split();
    let (outbound, mut outbound_rx) = mpsc::channel::<Message>(OUTBOUND_CAPACITY);
    let writer = tokio::spawn(async move {
        while let Some(message) = outbound_rx.recv().await {
            if sink.send(message).await.is_err() {
                break;
            }
        }
    });
    let mut writer = WriterGuard(writer);

    let Some(hello) = state.server().hello(identity_now()).ok() else {
        return;
    };
    if !queue_frame(&outbound, &hello) {
        return;
    }

    let caller = Authenticated {
        principal: identity.principal().clone(),
        expires_at_millis: identity.expires_at_millis(),
    };
    let mut attachment: Option<AttachmentId> = None;
    let mut attachment_generation: Option<u64> = None;
    let mut subscription: Option<WebSocketAttachmentGuard> = None;
    let mut mode: Option<AttachMode> = None;
    let mut attached_session: Option<String> = None;
    let mut attached_handle: Option<SessionHandle> = None;
    let mut seen = 0u64;
    let mut pending = VecDeque::<Envelope<Value>>::new();
    let mut close_after_pending = false;
    let expires_at = identity.expires_at_millis().map(|expires| {
        let remaining = expires.saturating_sub(identity_now()).max(0) as u64;
        Instant::now() + Duration::from_millis(remaining)
    });
    let mut authorization_checks = tokio::time::interval_at(
        Instant::now() + AUTHORIZATION_RECHECK,
        AUTHORIZATION_RECHECK,
    );
    authorization_checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        if let Some(frame) = pending.pop_front() {
            if !queue_frame(&outbound, &frame) {
                break;
            }
            continue;
        }
        if close_after_pending {
            break;
        }

        let event_wait =
            wait_for_session_events(attached_handle.clone(), seen, state.event_batch_limit());
        tokio::pin!(event_wait);
        tokio::select! {
            biased;
            inbound = source.next() => match inbound {
                Some(Ok(Message::Text(text))) => {
                    let frame = match serde_json::from_str::<Envelope<Value>>(&text) {
                        Ok(frame) => frame,
                        Err(_) => {
                            if !queue_frame(&outbound, &error_frame("INVALID_FRAME", "the frame is not a RAEP envelope", false)) { break; }
                            continue;
                        }
                    };
                    let now = identity_now();
                    if identity.is_expired(now) {
                        let _ = outbound.try_send(Message::Close(Some(CloseFrame { code: 4001, reason: "the credential expired".into() })));
                        break;
                    }
                    let is_attach = matches!(frame.kind, FrameType::Standard(StandardFrameType::SessionAttach));
                    let resource = if is_attach && frame.session_id.is_empty() {
                        "new".to_owned()
                    } else {
                        frame.session_id.clone()
                    };
                    if resource.is_empty() {
                        if !queue_frame(&outbound, &correlated_error(&frame, "INVALID_FRAME", "the frame addresses no session", false)) { break; }
                        continue;
                    }
                    if attached_session.as_deref().is_some_and(|attached| attached != resource) {
                        if !queue_frame(&outbound, &correlated_error(&frame, "FORBIDDEN", "connection is attached to another session", false)) { break; }
                        continue;
                    }
                    let operation = operation_name(&frame);
                    let authorization_resource = match operation_authorization_resource(&frame, &resource) {
                        Some(resource) => resource,
                        None => {
                            if !queue_frame(&outbound, &correlated_error(&frame, "INVALID_FRAME", "invalid operation authorization resource", false)) { break; }
                            continue;
                        }
                    };
                    let scope = match operation_scope(operation, &authorization_resource) {
                        Some(scope) => scope,
                        None => {
                            if !queue_frame(&outbound, &correlated_error(&frame, "INVALID_FRAME", "invalid operation or resource scope", false)) { break; }
                            continue;
                        }
                    };
                    match state.authorizer().authorize(&identity.subject(), &scope).await {
                        Ok(raep_ports::Authorization::Allowed) => {}
                        Ok(raep_ports::Authorization::Denied { reason }) => {
                            if !queue_frame(&outbound, &correlated_error(&frame, "FORBIDDEN", &reason, false)) { break; }
                            continue;
                        }
                        Err(_) => {
                            if !queue_frame(&outbound, &correlated_error(&frame, "UNAVAILABLE", "the policy could not be evaluated", true)) { break; }
                            continue;
                        }
                    }

                    let result = match request_session(&state, &resource, &frame).await {
                        Ok(mut handle) => {
                            state.server().dispatch(
                                &mut handle,
                                Request {
                                    frame: &frame,
                                    caller: &caller,
                                    attachment: attachment.as_ref(),
                                    attachment_generation,
                                    mode: mode.clone(),
                                    now_millis: now,
                                },
                            ).await
                        }
                        Err(error) => Err(error),
                    };
                    match result {
                        Ok(Outcome::Attached { session_id, attachment_id: id, mode: attached_mode, generation, created, last_seq }) => {
                            let handle = match state.server().session(&session_id) {
                                Ok(handle) => handle,
                                Err(error) => {
                                    if !queue_frame(&outbound, &correlated_error(&frame, error.wire_code(), &error.to_string(), error.retryable())) { break; }
                                    continue;
                                }
                            };
                            let resume_from_seq = frame.payload.get("resume_from_seq").and_then(Value::as_u64).unwrap_or(0);
                            mode = Some(attached_mode.clone());
                            attachment = Some(id.clone());
                            attachment_generation = Some(generation);
                            attached_session = Some(session_id.clone());
                            attached_handle = Some(handle.clone());
                            seen = resume_from_seq;
                            subscription = Some(WebSocketAttachmentGuard {
                                session: handle.clone(),
                                attachment: id,
                                generation,
                            });
                            let mut answer = answer_frame(
                                &frame,
                                FrameType::Standard(StandardFrameType::SessionAttached),
                                serde_json::json!({"created": created, "mode": attached_mode, "last_seq": last_seq}),
                            );
                            answer.session_id = session_id.clone();
                            if queue_frame_result(&outbound, &answer).is_err() { break; }
                            match handle.events_after(resume_from_seq, state.event_batch_limit(), MAX_REPLAY_BATCH_BYTES) {
                                Ok(events) => pending.extend(events),
                                Err(_) => {
                                    pending.push_back(recovery_required(&session_id));
                                    close_after_pending = true;
                                }
                            }
                        }
                        Ok(Outcome::Executed { outcome }) => {
                            let Some(answer) = operation_result_frame(&frame, outcome, false) else {
                                if !queue_frame(&outbound, &correlated_error(&frame, "INTERNAL", "could not encode the operation result", false)) { break; }
                                continue;
                            };
                            if queue_frame_result(&outbound, &answer).is_err() { break; }
                            if matches!(frame.kind, FrameType::Standard(StandardFrameType::SessionDetach)) {
                                attachment = None;
                                attachment_generation = None;
                                mode = None;
                                attached_session = None;
                                attached_handle = None;
                                subscription = None;
                            }
                        }
                        Ok(Outcome::InFlight) => {
                            if !queue_frame(&outbound, &correlated_error(&frame, "SESSION_BUSY", "the operation is still running", true)) { break; }
                        }
                        Ok(Outcome::Replayed { outcome: Some(outcome) }) => {
                            let Some(answer) = operation_result_frame(&frame, outcome, true) else {
                                if !queue_frame(&outbound, &correlated_error(&frame, "INTERNAL", "could not encode the replayed result", false)) { break; }
                                continue;
                            };
                            if queue_frame_result(&outbound, &answer).is_err() { break; }
                        }
                        Ok(Outcome::Replayed { outcome: None }) => {
                            if !queue_frame(&outbound, &correlated_error(&frame, "OUTCOME_NOT_RETAINED", "the original result is no longer retained", false)) { break; }
                        }
                        Ok(Outcome::Indeterminate) => {
                            if !queue_frame(&outbound, &correlated_error(&frame, "IDEMPOTENCY_CONFLICT", "the operation's outcome is indeterminate; reconcile before retrying", false)) { break; }
                        }
                        Err(error) => {
                            if !queue_frame(&outbound, &correlated_error(&frame, error.wire_code(), &error.to_string(), error.retryable())) { break; }
                        }
                    }
                }
                Some(Ok(Message::Binary(_))) => {
                    let _ = outbound.try_send(Message::Close(Some(CloseFrame { code: 4400, reason: "RAEP requires text JSON frames".into() })));
                    break;
                }
                Some(Ok(Message::Ping(payload))) => {
                    if outbound.try_send(Message::Pong(payload)).is_err() { break; }
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
            },
            events = &mut event_wait => match events {
                Ok(events) => {
                    for event in events {
                        let Some(sequence) = event.seq else {
                            pending.push_back(recovery_required(attached_session.as_deref().unwrap_or_default()));
                            close_after_pending = true;
                            break;
                        };
                        if seen.checked_add(1) != Some(sequence) {
                            pending.push_back(recovery_required(attached_session.as_deref().unwrap_or_default()));
                            close_after_pending = true;
                            break;
                        }
                        seen = sequence;
                        pending.push_back(event);
                    }
                }
                Err(_) => {
                    pending.push_back(recovery_required(attached_session.as_deref().unwrap_or_default()));
                    close_after_pending = true;
                }
            },
            _ = authorization_checks.tick() => {
                if identity.is_expired(identity_now()) {
                    pending.push_back(error_frame("UNAUTHENTICATED", "the credential expired", false));
                    close_after_pending = true;
                    continue;
                }
                if let Some(session_id) = attached_session.as_deref() {
                    let attachment_is_current = match (
                        attached_handle.as_ref(),
                        attachment.as_ref(),
                        attachment_generation,
                        mode.as_ref(),
                    ) {
                        (Some(session), Some(id), Some(generation), Some(mode)) => session
                            .lock()
                            .attachments()
                            .generation_for(id, &identity.subject(), mode)
                            == Some(generation),
                        _ => false,
                    };
                    if !attachment_is_current {
                        pending.push_back(error_frame(
                            "FORBIDDEN",
                            "the attachment generation was revoked",
                            false,
                        ));
                        close_after_pending = true;
                        continue;
                    }
                    match operation_scope("session.observe", session_id) {
                        Some(scope) => match state.authorizer().authorize(&identity.subject(), &scope).await {
                            Ok(raep_ports::Authorization::Allowed) => {}
                            Ok(raep_ports::Authorization::Denied { reason }) => {
                                pending.push_back(error_frame("FORBIDDEN", &reason, false));
                                close_after_pending = true;
                            }
                            Err(_) => {
                                pending.push_back(error_frame("UNAVAILABLE", "the policy could not be evaluated", true));
                                close_after_pending = true;
                            }
                        },
                        None => {
                            pending.push_back(error_frame("INVALID_FRAME", "invalid session identifier", false));
                            close_after_pending = true;
                        }
                    }
                }
            },
            _ = expiry_sleep(expires_at) => {
                let _ = outbound.try_send(Message::Close(Some(CloseFrame { code: 4001, reason: "the credential expired".into() })));
                break;
            },
            _ = &mut writer.0 => break,
        }
    }
    drop(outbound);
    writer.0.abort();
    drop(subscription);
}

struct WriterGuard(JoinHandle<()>);

impl Drop for WriterGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct WebSocketAttachmentGuard {
    session: SessionHandle,
    attachment: AttachmentId,
    generation: u64,
}

impl Drop for WebSocketAttachmentGuard {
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

async fn wait_for_session_events(
    session: Option<SessionHandle>,
    last_seen: u64,
    max_items: usize,
) -> Result<Vec<Envelope<Value>>, raep_core::DeliveryError> {
    match session {
        Some(session) => {
            session
                .wait_for_events_after(last_seen, max_items, MAX_REPLAY_BATCH_BYTES)
                .await
        }
        None => std::future::pending().await,
    }
}

async fn expiry_sleep(expires_at: Option<Instant>) {
    match expires_at {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending::<()>().await,
    }
}

fn queue_frame(outbound: &mpsc::Sender<Message>, frame: &Envelope<Value>) -> bool {
    let Ok(text) = serde_json::to_string(frame) else {
        return false;
    };
    outbound.try_send(Message::Text(text.into())).is_ok()
}

fn queue_frame_result(outbound: &mpsc::Sender<Message>, frame: &Envelope<Value>) -> Result<(), ()> {
    if queue_frame(outbound, frame) {
        Ok(())
    } else {
        Err(())
    }
}

fn answer_frame(request: &Envelope<Value>, kind: FrameType, payload: Value) -> Envelope<Value> {
    let mut answer = Envelope::new(kind, payload, identity_now());
    answer.session_id = request.session_id.clone();
    answer.reference = Some(request.id.clone());
    answer
}

fn operation_result_frame(
    request: &Envelope<Value>,
    result: raep_types::OperationResult,
    replayed: bool,
) -> Option<Envelope<Value>> {
    let payload =
        serde_json::to_value(raep_types::OperationResultPayload { result, replayed }).ok()?;
    Some(answer_frame(
        request,
        FrameType::Standard(StandardFrameType::OperationResult),
        payload,
    ))
}

fn correlated_error(
    request: &Envelope<Value>,
    code: &str,
    message: &str,
    retryable: bool,
) -> Envelope<Value> {
    answer_frame(
        request,
        FrameType::Standard(StandardFrameType::Error),
        serde_json::json!({"code": code, "message": message, "retryable": retryable}),
    )
}

fn error_frame(code: &str, message: &str, retryable: bool) -> Envelope<Value> {
    Envelope::new(
        FrameType::Standard(StandardFrameType::Error),
        serde_json::json!({"code": code, "message": message, "retryable": retryable}),
        identity_now(),
    )
}

fn recovery_required(session_id: &str) -> Envelope<Value> {
    let mut frame = error_frame(
        "REPLAY_UNAVAILABLE",
        "the replay window no longer holds the requested events; rebuild from SESSION_STATE before reconnecting",
        false,
    );
    frame.session_id = session_id.to_owned();
    frame
}
