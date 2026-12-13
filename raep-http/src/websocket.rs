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
    operation_scopes, request_session,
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
use futures_util::{FutureExt, SinkExt, StreamExt};
use raep_server::{
    attachments::AttachmentId,
    dispatch::{AdmissionBarrier, Authenticated, Outcome, Request},
    SessionHandle,
};
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType};
use serde_json::Value;
use std::{collections::VecDeque, panic::AssertUnwindSafe, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
    time::Instant,
};

const OUTBOUND_CAPACITY: usize = 32;
const WS_EVENT_BATCH_ITEMS: usize = 32;
const MAX_PENDING_FRAMES: usize = 96;
const MAX_IN_FLIGHT_COMMANDS: usize = 16;
const MAX_IN_FLIGHT_CANCELLATIONS: usize = 4;
const AUTHORIZATION_RECHECK: Duration = Duration::from_secs(15);
const AUTHORIZATION_TIMEOUT: Duration = Duration::from_secs(5);
const AUTH_EXPIRING_WINDOW: Duration = Duration::from_secs(60);
const AUTH_REFRESH_SAFETY_MARGIN: Duration = Duration::from_secs(5);
const AUTH_REFRESH_TIMEOUT: Duration = Duration::from_secs(5);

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

async fn connection<A, U>(state: Arc<SharedState<A, U>>, socket: WebSocket, mut identity: Identity)
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    let (mut sink, mut source) = socket.split();
    let (outbound, mut outbound_rx) = mpsc::channel::<Message>(OUTBOUND_CAPACITY);
    let (close_tx, mut close_rx) = oneshot::channel::<Message>();
    let writer = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                close = &mut close_rx => {
                    if let Ok(message) = close {
                        let _ = tokio::time::timeout(Duration::from_millis(500), sink.send(message)).await;
                    }
                    break;
                }
                message = outbound_rx.recv() => match message {
                    Some(message) => {
                        let is_close = matches!(message, Message::Close(_));
                        if send_or_close(&mut sink, &mut close_rx, message).await.is_err() || is_close {
                            break;
                        }
                    }
                    None => break,
                }
            }
        }
    });
    let mut writer = WriterGuard::new(writer, close_tx);
    let mut pending = VecDeque::<Envelope<Value>>::new();
    let mut pending_pongs = VecDeque::new();

    let Some(hello) = state.server().hello(identity_now()).ok() else {
        return;
    };
    if !queue_frame(&outbound, &mut pending, &hello) {
        return;
    }

    let mut caller = Authenticated {
        principal: identity.principal().clone(),
        expires_at_millis: identity.expires_at_millis(),
    };
    let mut command_tasks = JoinSet::<CommandCompletion>::new();
    let mut refresh_tasks = JoinSet::<RefreshCompletion>::new();
    let mut refresh_pending = false;
    let mut active_commands = 0usize;
    let mut active_cancellations = 0usize;
    let mut admission_tail: Option<oneshot::Receiver<()>> = None;
    let mut attachment_pending = false;
    let mut attachment: Option<AttachmentId> = None;
    let mut attachment_generation: Option<u64> = None;
    let mut subscription: Option<WebSocketAttachmentGuard> = None;
    let mut mode: Option<AttachMode> = None;
    let mut attached_session: Option<String> = None;
    let mut attached_handle: Option<SessionHandle> = None;
    let mut seen = 0u64;
    let mut close_after_pending = false;
    let mut deferred_close = None;
    let mut next_authorization_check = Instant::now() + AUTHORIZATION_RECHECK;
    let mut expires_at = identity_expiry_deadline(&identity);
    let mut auth_expiring_at = auth_expiring_deadline(&identity);
    loop {
        if close_after_pending && pending.is_empty() {
            if let Some(close) = deferred_close.take() {
                writer.request_close(close);
            }
            break;
        }

        let event_wait = wait_for_session_events(
            attached_handle.clone(),
            seen,
            state.event_batch_limit().min(WS_EVENT_BATCH_ITEMS),
        );
        tokio::pin!(event_wait);
        tokio::select! {
            inbound = source.next() => match inbound {
                Some(Ok(Message::Text(text))) => {
                    let frame = match serde_json::from_str::<Envelope<Value>>(&text) {
                        Ok(frame) => frame,
                        Err(_) => {
                            if !queue_frame(&outbound, &mut pending, &error_frame("INVALID_FRAME", "the frame is not a RAEP envelope", false)) { break; }
                            continue;
                        }
                    };
                    if identity.is_expired(identity_now()) {
                        writer.request_close(Message::Close(Some(CloseFrame { code: 4001, reason: "the credential expired".into() })));
                        break;
                    }
                    if matches!(frame.kind, FrameType::Standard(StandardFrameType::AuthRefresh)) {
                        if !frame.session_id.is_empty() {
                            if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "INVALID_FRAME", "AUTH_REFRESH is connection-scoped", false)) { break; }
                            continue;
                        }
                        if refresh_pending {
                            if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "SESSION_BUSY", "a credential refresh is already being validated", true)) { break; }
                            continue;
                        }
                        let refresh = match serde_json::from_value::<raep_types::AuthRefresh>(frame.payload.clone()) {
                            Ok(refresh) if !refresh.token.is_empty() => refresh,
                            _ => {
                                if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "INVALID_FRAME", "AUTH_REFRESH requires a bearer token", false)) { break; }
                                continue;
                            }
                        };
                        refresh_pending = true;
                        let task_state = state.clone();
                        let task_session = attached_session.clone();
                        let task_handle = attached_handle.clone();
                        let task_attachment = attachment.clone();
                        let task_generation = attachment_generation;
                        let task_mode = mode.clone();
                        refresh_tasks.spawn(async move {
                            let refreshed = tokio::time::timeout(
                                AUTH_REFRESH_TIMEOUT,
                                task_state.refresh_credential(&refresh.token),
                            )
                            .await;
                            let refreshed = match refreshed {
                                Ok(Ok(identity)) => identity,
                                Ok(Err(_)) => return RefreshCompletion { frame, result: Err(RefreshFailure::Unauthenticated) },
                                Err(_) => return RefreshCompletion { frame, result: Err(RefreshFailure::Unavailable) },
                            };
                            if refreshed.is_expired(identity_now()) || refreshed.expires_at_millis().is_none() {
                                return RefreshCompletion { frame, result: Err(RefreshFailure::Unauthenticated) };
                            }
                            if task_session.is_some() || task_handle.is_some() || task_attachment.is_some() || task_generation.is_some() || task_mode.is_some() {
                                let (Some(session_id), Some(handle), Some(attachment), Some(generation), Some(mode)) = (
                                    task_session.as_deref(),
                                    task_handle.as_ref(),
                                    task_attachment.as_ref(),
                                    task_generation,
                                    task_mode.as_ref(),
                                ) else {
                                    return RefreshCompletion { frame, result: Err(RefreshFailure::Revoked) };
                                };
                                if !attachment_generation_is_current(&refreshed, Some(handle), Some(attachment), Some(generation), Some(mode)) {
                                    return RefreshCompletion { frame, result: Err(RefreshFailure::Revoked) };
                                }
                                let denial = revalidate_authority(
                                    &task_state,
                                    &refreshed,
                                    Some(session_id),
                                    Some(handle),
                                    Some(attachment),
                                    Some(generation),
                                    Some(mode),
                                ).await;
                                if let Some(denial) = denial {
                                    let code = denial.payload.get("code").and_then(Value::as_str).unwrap_or("FORBIDDEN");
                                    let failure = if code == "UNAVAILABLE" { RefreshFailure::Unavailable } else { RefreshFailure::Revoked };
                                    return RefreshCompletion { frame, result: Err(failure) };
                                }
                            }
                            RefreshCompletion { frame, result: Ok(refreshed) }
                        });
                        continue;
                    }
                    let is_attach = matches!(frame.kind, FrameType::Standard(StandardFrameType::SessionAttach));
                    let is_cancel = matches!(
                        frame.kind,
                        FrameType::Standard(
                            StandardFrameType::CancelTurn | StandardFrameType::CancelJob
                        )
                    );
                    let resource = if is_attach && frame.session_id.is_empty() {
                        "new"
                    } else {
                        frame.session_id.as_str()
                    };
                    if resource.is_empty() {
                        if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "INVALID_FRAME", "the frame addresses no session", false)) { break; }
                        continue;
                    }
                    if attached_session.as_deref().is_some_and(|attached| attached != resource) {
                        if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "FORBIDDEN", "connection is attached to another session", false)) { break; }
                        continue;
                    }
                    if attachment_pending {
                        if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "SESSION_BUSY", "the attachment is still being authorized", true)) { break; }
                        continue;
                    }
                    let reserved_output = pending
                        .len()
                        .saturating_add(active_commands)
                        .saturating_add(active_cancellations);
                    if reserved_output >= MAX_PENDING_FRAMES
                        || (is_cancel && active_cancellations >= MAX_IN_FLIGHT_CANCELLATIONS)
                        || (!is_cancel && active_commands >= MAX_IN_FLIGHT_COMMANDS)
                    {
                        if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "SESSION_BUSY", "the connection command limit is reached", true)) { break; }
                        continue;
                    }
                    if is_attach {
                        attachment_pending = true;
                    }
                    let admission_ticket = if requires_ordered_admission(&frame) {
                        let (release, admitted) = oneshot::channel();
                        let previous = admission_tail.replace(admitted);
                        Some(AdmissionTicket {
                            previous,
                            release: Some(release),
                        })
                    } else {
                        None
                    };
                    let fallback_frame = frame.clone();
                    let task_state = state.clone();
                    let task_identity = identity.clone();
                    let task_caller = caller.clone();
                    let task_attachment = attachment.clone();
                    let task_generation = attachment_generation;
                    let task_mode = mode.clone();
                    let task = process_command(
                        task_state,
                        CommandContext {
                            identity: task_identity,
                            caller: task_caller,
                            frame,
                            is_attach,
                            is_cancel,
                            attached_session: attached_session.clone(),
                            attachment: task_attachment,
                            attachment_generation: task_generation,
                            mode: task_mode,
                            admission_ticket,
                        },
                    );
                    command_tasks.spawn(async move {
                        AssertUnwindSafe(task)
                            .catch_unwind()
                            .await
                            .unwrap_or(CommandCompletion {
                                frame: fallback_frame,
                                is_attach,
                                is_cancel,
                                result: Err(CommandFailure::Panicked),
                            })
                    });
                    if is_cancel {
                        active_cancellations += 1;
                    } else {
                        active_commands += 1;
                    }
                }
                Some(Ok(Message::Binary(_))) => {
                    let _ = outbound.try_send(Message::Close(Some(CloseFrame { code: 4400, reason: "RAEP requires text JSON frames".into() })));
                    break;
                }
                Some(Ok(Message::Ping(payload))) => {
                    if pending_pongs.len() >= 16 { break; }
                    pending_pongs.push_back(payload);
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
            },
            completed = command_tasks.join_next(), if !command_tasks.is_empty() => match completed {
                Some(Ok(completion)) => {
                    if completion.is_cancel {
                        active_cancellations = active_cancellations.saturating_sub(1);
                    } else {
                        active_commands = active_commands.saturating_sub(1);
                    }
                    if completion.is_attach {
                        attachment_pending = false;
                    }
                    let frame = completion.frame;
                    match completion.result {
                        Ok(Outcome::Attached { session_id, attachment_id: id, mode: attached_mode, generation, created, last_seq }) => {
                            let handle = match state.server().session(&session_id) {
                                Ok(handle) => handle,
                                Err(error) => {
                                    if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, error.wire_code(), &error.to_string(), error.retryable())) { break; }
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
                            if queue_frame_result(&outbound, &mut pending, &answer).is_err() { break; }
                            match handle.events_after(resume_from_seq, state.event_batch_limit().min(WS_EVENT_BATCH_ITEMS), MAX_REPLAY_BATCH_BYTES) {
                                Ok(events) => {
                                    for event in events {
                                        let Some(sequence) = event.seq else {
                                            pending.push_back(recovery_required(&session_id));
                                            close_after_pending = true;
                                            break;
                                        };
                                        if seen.checked_add(1) != Some(sequence) {
                                            pending.push_back(recovery_required(&session_id));
                                            close_after_pending = true;
                                            break;
                                        }
                                        seen = sequence;
                                        pending.push_back(event);
                                    }
                                }
                                Err(_) => {
                                    pending.push_back(recovery_required(&session_id));
                                    close_after_pending = true;
                                }
                            }
                        }
                        Ok(Outcome::Executed { outcome }) => {
                            let Some(answer) = operation_result_frame(&frame, outcome, false) else {
                                if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "INTERNAL", "could not encode the operation result", false)) { break; }
                                continue;
                            };
                            if queue_frame_result(&outbound, &mut pending, &answer).is_err() { break; }
                            if matches!(frame.kind, FrameType::Standard(StandardFrameType::SessionDetach)) {
                                attachment = None;
                                attachment_generation = None;
                                mode = None;
                                attached_session = None;
                                attached_handle = None;
                                subscription = None;
                            }
                        }
                        Ok(Outcome::Response { kind, payload }) => {
                            let is_job_state = kind == StandardFrameType::JobState;
                            let mut answer = answer_frame(
                                &frame,
                                FrameType::Standard(kind),
                                payload,
                            );
                            if is_job_state {
                                if let Some(job_id) = answer.payload.get("job_id").and_then(Value::as_str) {
                                    answer.job_id = raep_types::JobId::new(job_id.to_owned()).ok();
                                }
                            }
                            if queue_frame_result(&outbound, &mut pending, &answer).is_err() { break; }
                        }
                        Ok(Outcome::EventPublished { .. }) => {}
                        Ok(Outcome::InFlight) => {
                            if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "SESSION_BUSY", "the operation is still running", true)) { break; }
                        }
                        Ok(Outcome::Replayed { outcome: Some(outcome) }) => {
                            let Some(answer) = operation_result_frame(&frame, outcome, true) else {
                                if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "INTERNAL", "could not encode the replayed result", false)) { break; }
                                continue;
                            };
                            if queue_frame_result(&outbound, &mut pending, &answer).is_err() { break; }
                        }
                        Ok(Outcome::Replayed { outcome: None }) => {
                            if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "OUTCOME_NOT_RETAINED", "the original result is no longer retained", false)) { break; }
                        }
                        Ok(Outcome::Indeterminate) => {
                            if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "IDEMPOTENCY_CONFLICT", "the operation's outcome is indeterminate; reconcile before retrying", false)) { break; }
                        }
                        Err(CommandFailure::Wire { code, message, retryable }) => {
                            if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, &code, &message, retryable)) { break; }
                        }
                        Err(CommandFailure::Server(error)) => {
                            if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, error.wire_code(), &error.to_string(), error.retryable())) { break; }
                        }
                        Err(CommandFailure::Panicked) => {
                            if !queue_frame(&outbound, &mut pending, &correlated_error(&frame, "INTERNAL", "the supervised command failed", false)) { break; }
                        }
                    }
                }
                Some(Err(_)) | None => break,
            },
            completed = refresh_tasks.join_next(), if !refresh_tasks.is_empty() => match completed {
                Some(Ok(completion)) => {
                    refresh_pending = false;
                    match completion.result {
                        Ok(refreshed) => {
                            let Some(expires_millis) = refreshed.expires_at_millis() else {
                                if !queue_frame(&outbound, &mut pending, &correlated_error(&completion.frame, "UNAUTHENTICATED", "the refreshed credential has no expiry", false)) { break; }
                                close_after_pending = true;
                                deferred_close = Some(Message::Close(Some(CloseFrame { code: 4001, reason: "the credential could not be refreshed".into() })));
                                continue;
                            };
                            identity = refreshed;
                            caller = Authenticated {
                                principal: identity.principal().clone(),
                                expires_at_millis: Some(expires_millis),
                            };
                            expires_at = identity_expiry_deadline(&identity);
                            auth_expiring_at = auth_expiring_deadline(&identity);
                            let answer = answer_frame(
                                &completion.frame,
                                FrameType::Standard(StandardFrameType::AuthRefreshed),
                                serde_json::json!({"expires_at": expires_millis}),
                            );
                            if queue_frame_result(&outbound, &mut pending, &answer).is_err() { break; }
                        }
                        Err(failure) => {
                            if matches!(failure, RefreshFailure::Revoked) {
                                writer.request_close(Message::Close(Some(CloseFrame {
                                    code: 4003,
                                    reason: "the refreshed credential no longer authorizes this attachment".into(),
                                })));
                                break;
                            }
                            pending.clear();
                            let (code, message, close) = match failure {
                                RefreshFailure::Unauthenticated => ("UNAUTHENTICATED", "the refreshed credential was rejected", Some(4001)),
                                RefreshFailure::Unavailable => ("UNAVAILABLE", "the credential or policy could not be validated", None),
                                RefreshFailure::Revoked => unreachable!("revoked refresh closed above"),
                            };
                            if !queue_frame(&outbound, &mut pending, &correlated_error(&completion.frame, code, message, close.is_none())) { break; }
                            if let Some(code) = close {
                                close_after_pending = true;
                                deferred_close = Some(Message::Close(Some(CloseFrame { code, reason: message.into() })));
                            }
                        }
                    }
                }
                Some(Err(_)) | None => break,
            },
            permit = outbound.reserve(), if !pending.is_empty() || !pending_pongs.is_empty() => match permit {
                Ok(permit) => {
                    if identity.is_expired(identity_now()) {
                        writer.request_close(Message::Close(Some(CloseFrame { code: 4001, reason: "the credential expired".into() })));
                        break;
                    }
                    if Instant::now() >= next_authorization_check {
                        next_authorization_check = Instant::now() + AUTHORIZATION_RECHECK;
                        let denial = revalidate_authority(
                            &state,
                            &identity,
                            attached_session.as_deref(),
                            attached_handle.as_ref(),
                            attachment.as_ref(),
                            attachment_generation,
                            mode.as_ref(),
                        ).await;
                        if identity.is_expired(identity_now()) {
                            writer.request_close(Message::Close(Some(CloseFrame { code: 4001, reason: "the credential expired".into() })));
                            break;
                        }
                        if !attachment_generation_is_current(
                            &identity,
                            attached_handle.as_ref(),
                            attachment.as_ref(),
                            attachment_generation,
                            mode.as_ref(),
                        ) {
                            writer.request_close(Message::Close(Some(CloseFrame { code: 4003, reason: "the attachment authority was revoked".into() })));
                            break;
                        }
                        if denial.is_some() {
                            // Queued data has already passed the prior policy
                            // check. Abort the writer so no buffered frame is
                            // emitted after this revocation was detected.
                            writer.request_close(Message::Close(Some(CloseFrame { code: 4003, reason: "the authority was revoked".into() })));
                            break;
                        }
                    }
                    if identity.is_expired(identity_now()) {
                        writer.request_close(Message::Close(Some(CloseFrame { code: 4001, reason: "the credential expired".into() })));
                        break;
                    }
                    if !attachment_generation_is_current(
                        &identity,
                        attached_handle.as_ref(),
                        attachment.as_ref(),
                        attachment_generation,
                        mode.as_ref(),
                    ) {
                        writer.request_close(Message::Close(Some(CloseFrame { code: 4003, reason: "the attachment authority was revoked".into() })));
                        break;
                    }
                    if let Some(pong) = pending_pongs.pop_front() {
                        permit.send(Message::Pong(pong));
                    } else if let Some(frame) = pending.pop_front() {
                        let Ok(text) = serde_json::to_string(&frame) else { break; };
                        permit.send(Message::Text(text.into()));
                    }
                }
                Err(_) => break,
            },
            events = &mut event_wait, if pending.is_empty() => match events {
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
            _ = tokio::time::sleep_until(next_authorization_check) => {
                next_authorization_check = Instant::now() + AUTHORIZATION_RECHECK;
                if identity.is_expired(identity_now()) {
                    writer.request_close(Message::Close(Some(CloseFrame { code: 4001, reason: "the credential expired".into() })));
                    break;
                }
                let denial = revalidate_authority(
                    &state,
                    &identity,
                    attached_session.as_deref(),
                    attached_handle.as_ref(),
                    attachment.as_ref(),
                    attachment_generation,
                    mode.as_ref(),
                ).await;
                if identity.is_expired(identity_now()) {
                    writer.request_close(Message::Close(Some(CloseFrame { code: 4001, reason: "the credential expired".into() })));
                    break;
                }
                if !attachment_generation_is_current(
                    &identity,
                    attached_handle.as_ref(),
                    attachment.as_ref(),
                    attachment_generation,
                    mode.as_ref(),
                ) {
                    writer.request_close(Message::Close(Some(CloseFrame { code: 4003, reason: "the attachment authority was revoked".into() })));
                    break;
                }
                if denial.is_some() {
                    // A revocation must not leave already queued event frames
                    // draining through the writer after detection. Close the
                    // carrier immediately; the client resumes from its ACKed
                    // cursor on a newly authorized attachment.
                    writer.request_close(Message::Close(Some(CloseFrame { code: 4003, reason: "the authority was revoked".into() })));
                    break;
                }
            },
            _ = expiry_sleep(auth_expiring_at), if auth_expiring_at.is_some() => {
                let Some(expires_millis) = identity.expires_at_millis() else { continue; };
                let refresh_before = expires_millis.saturating_sub(AUTH_REFRESH_SAFETY_MARGIN.as_millis() as i64);
                let expiring = Envelope::new(
                    FrameType::Standard(StandardFrameType::AuthExpiring),
                    serde_json::json!({"expires_at": expires_millis, "refresh_before": refresh_before}),
                    identity_now(),
                );
                auth_expiring_at = None;
                if !queue_frame(&outbound, &mut pending, &expiring) { break; }
            },
            _ = expiry_sleep(expires_at) => {
                writer.request_close(Message::Close(Some(CloseFrame { code: 4001, reason: "the credential expired".into() })));
                break;
            },
            _ = &mut writer.task => break,
        }
    }
    drop(outbound);
    command_tasks.abort_all();
    refresh_tasks.abort_all();
    writer.finish().await;
    drop(subscription);
}

enum CommandFailure {
    Server(raep_server::ServerError),
    Wire {
        code: String,
        message: String,
        retryable: bool,
    },
    Panicked,
}

struct CommandCompletion {
    frame: Envelope<Value>,
    is_attach: bool,
    is_cancel: bool,
    result: Result<Outcome, CommandFailure>,
}

struct RefreshCompletion {
    frame: Envelope<Value>,
    result: Result<Identity, RefreshFailure>,
}

enum RefreshFailure {
    Unauthenticated,
    Revoked,
    Unavailable,
}

struct CommandContext {
    identity: Identity,
    caller: Authenticated,
    frame: Envelope<Value>,
    is_attach: bool,
    is_cancel: bool,
    attached_session: Option<String>,
    attachment: Option<AttachmentId>,
    attachment_generation: Option<u64>,
    mode: Option<AttachMode>,
    admission_ticket: Option<AdmissionTicket>,
}

struct AdmissionTicket {
    previous: Option<oneshot::Receiver<()>>,
    release: Option<oneshot::Sender<()>>,
}

async fn process_command<A, U>(
    state: Arc<SharedState<A, U>>,
    command: CommandContext,
) -> CommandCompletion
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    let CommandContext {
        identity,
        caller,
        frame,
        is_attach,
        is_cancel,
        attached_session,
        attachment,
        attachment_generation,
        mode,
        mut admission_ticket,
    } = command;
    let failure = |code: &str, message: String, retryable: bool| CommandFailure::Wire {
        code: code.to_owned(),
        message,
        retryable,
    };
    let result = async {
        let now = identity_now();
        if identity.is_expired(now) {
            return Err(CommandFailure::Server(raep_server::ServerError::Expired));
        }
        let resource = if is_attach && frame.session_id.is_empty() {
            "new".to_owned()
        } else {
            frame.session_id.clone()
        };
        if resource.is_empty() {
            return Err(failure(
                "INVALID_FRAME",
                "the frame addresses no session".to_owned(),
                false,
            ));
        }
        if attached_session
            .as_deref()
            .is_some_and(|attached| attached != resource)
        {
            return Err(failure(
                "FORBIDDEN",
                "connection is attached to another session".to_owned(),
                false,
            ));
        }
        let operation = operation_name(&frame);
        let authorization_resource = operation_authorization_resource(&frame, &resource)
            .ok_or_else(|| {
                failure(
                    "INVALID_FRAME",
                    "invalid operation authorization resource".to_owned(),
                    false,
                )
            })?;
        let scopes = operation_scopes(operation, &authorization_resource).ok_or_else(|| {
            failure(
                "INVALID_FRAME",
                "invalid operation or resource scope".to_owned(),
                false,
            )
        })?;
        for scope in scopes {
            match tokio::time::timeout(
                AUTHORIZATION_TIMEOUT,
                state.authorizer().authorize(&identity.subject(), &scope),
            )
            .await
            {
                Ok(Ok(raep_ports::Authorization::Allowed)) => {}
                Ok(Ok(raep_ports::Authorization::Denied { reason })) => {
                    return Err(failure("FORBIDDEN", reason, false));
                }
                Ok(Err(_)) | Err(_) => {
                    return Err(failure(
                        "UNAVAILABLE",
                        "the policy could not be evaluated".to_owned(),
                        true,
                    ));
                }
            }
        }
        if identity.is_expired(identity_now()) {
            return Err(CommandFailure::Server(raep_server::ServerError::Expired));
        }
        if let Some(previous) = admission_ticket
            .as_mut()
            .and_then(|ticket| ticket.previous.take())
        {
            // A preceding rejected or cancelled command drops its sender;
            // either way its place in the receive-order chain is released.
            let _ = previous.await;
        }
        if identity.is_expired(identity_now()) {
            return Err(CommandFailure::Server(raep_server::ServerError::Expired));
        }
        let mut handle = request_session(&state, &resource, &frame)
            .await
            .map_err(CommandFailure::Server)?;
        if identity.is_expired(identity_now()) {
            return Err(CommandFailure::Server(raep_server::ServerError::Expired));
        }
        let dispatch_now = identity_now();
        let admission_barrier = admission_ticket.map(|mut ticket| {
            AdmissionBarrier::new(move || {
                if let Some(release) = ticket.release.take() {
                    let _ = release.send(());
                }
            })
        });
        state
            .server()
            .dispatch(
                &mut handle,
                Request {
                    frame: &frame,
                    caller: &caller,
                    attachment: attachment.as_ref(),
                    attachment_generation,
                    mode,
                    now_millis: dispatch_now,
                },
                admission_barrier,
            )
            .await
            .map_err(CommandFailure::Server)
    }
    .await;
    CommandCompletion {
        frame,
        is_attach,
        is_cancel,
        result,
    }
}

fn requires_ordered_admission(frame: &Envelope<Value>) -> bool {
    matches!(
        frame.kind,
        FrameType::Standard(
            StandardFrameType::SessionAttach
                | StandardFrameType::SessionDetach
                | StandardFrameType::Ack
                | StandardFrameType::UserInput
                | StandardFrameType::CancelTurn
                | StandardFrameType::CancelJob
                | StandardFrameType::SessionConfigure
        )
    )
}

struct WriterGuard {
    task: JoinHandle<()>,
    close_tx: Option<oneshot::Sender<Message>>,
    close_requested: bool,
}

impl WriterGuard {
    fn new(task: JoinHandle<()>, close_tx: oneshot::Sender<Message>) -> Self {
        Self {
            task,
            close_tx: Some(close_tx),
            close_requested: false,
        }
    }

    fn request_close(&mut self, message: Message) {
        self.close_requested = true;
        if let Some(close_tx) = self.close_tx.take() {
            let _ = close_tx.send(message);
        }
    }

    async fn finish(&mut self) {
        if self.close_requested {
            if tokio::time::timeout(Duration::from_secs(1), &mut self.task)
                .await
                .is_err()
            {
                self.task.abort();
            }
        } else {
            self.task.abort();
        }
    }
}

impl Drop for WriterGuard {
    fn drop(&mut self) {
        self.task.abort();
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

fn identity_expiry_deadline(identity: &Identity) -> Option<Instant> {
    identity.expires_at_millis().map(|expires| {
        let remaining = expires.saturating_sub(identity_now()).max(0) as u64;
        Instant::now() + Duration::from_millis(remaining)
    })
}

fn auth_expiring_deadline(identity: &Identity) -> Option<Instant> {
    identity.expires_at_millis().map(|expires| {
        let announce_at = expires.saturating_sub(AUTH_EXPIRING_WINDOW.as_millis() as i64);
        let remaining = announce_at.saturating_sub(identity_now()).max(0) as u64;
        Instant::now() + Duration::from_millis(remaining)
    })
}

fn queue_frame(
    _outbound: &mpsc::Sender<Message>,
    pending: &mut VecDeque<Envelope<Value>>,
    frame: &Envelope<Value>,
) -> bool {
    if serde_json::to_string(frame).is_err() {
        return false;
    }
    if pending.len() >= MAX_PENDING_FRAMES {
        return false;
    }
    pending.push_back(frame.clone());
    true
}

fn queue_frame_result(
    outbound: &mpsc::Sender<Message>,
    pending: &mut VecDeque<Envelope<Value>>,
    frame: &Envelope<Value>,
) -> Result<(), ()> {
    if queue_frame(outbound, pending, frame) {
        Ok(())
    } else {
        Err(())
    }
}

async fn revalidate_authority<A, U>(
    state: &SharedState<A, U>,
    identity: &Identity,
    session_id: Option<&str>,
    session: Option<&SessionHandle>,
    attachment: Option<&AttachmentId>,
    generation: Option<u64>,
    mode: Option<&AttachMode>,
) -> Option<Envelope<Value>>
where
    A: raep_ports::Authorizer,
    U: raep_ports::Authenticator,
{
    if identity.is_expired(identity_now()) {
        return Some(error_frame(
            "UNAUTHENTICATED",
            "the credential expired",
            false,
        ));
    }
    let session_id = session_id?;
    if !attachment_generation_is_current(identity, session, attachment, generation, mode) {
        return Some(error_frame(
            "FORBIDDEN",
            "the attachment generation was revoked",
            false,
        ));
    }
    let Some(scope) = operation_scope("session.observe", session_id) else {
        return Some(error_frame(
            "INVALID_FRAME",
            "invalid session identifier",
            false,
        ));
    };
    let decision = tokio::time::timeout(
        AUTHORIZATION_TIMEOUT,
        state.authorizer().authorize(&identity.subject(), &scope),
    )
    .await;
    if identity.is_expired(identity_now()) {
        return Some(error_frame(
            "UNAUTHENTICATED",
            "the credential expired",
            false,
        ));
    }
    if !attachment_generation_is_current(identity, session, attachment, generation, mode) {
        return Some(error_frame(
            "FORBIDDEN",
            "the attachment generation was revoked",
            false,
        ));
    }
    match decision {
        Ok(Ok(raep_ports::Authorization::Allowed)) => None,
        Ok(Ok(raep_ports::Authorization::Denied { reason })) => {
            Some(error_frame("FORBIDDEN", &reason, false))
        }
        Ok(Err(_)) | Err(_) => Some(error_frame(
            "UNAVAILABLE",
            "the policy could not be evaluated",
            true,
        )),
    }
}

fn attachment_generation_is_current(
    identity: &Identity,
    session: Option<&SessionHandle>,
    attachment: Option<&AttachmentId>,
    generation: Option<u64>,
    mode: Option<&AttachMode>,
) -> bool {
    match (session, attachment, generation, mode) {
        (None, None, None, None) => true,
        (Some(session), Some(id), Some(generation), Some(mode)) => {
            session
                .lock()
                .attachments()
                .generation_for(id, &identity.subject(), mode)
                == Some(generation)
        }
        _ => false,
    }
}

async fn send_or_close<S>(
    sink: &mut S,
    close_rx: &mut oneshot::Receiver<Message>,
    message: Message,
) -> Result<(), ()>
where
    S: futures_util::Sink<Message> + Unpin,
{
    let mut send = Box::pin(sink.send(message));
    tokio::select! {
        biased;
        close = &mut *close_rx => {
            drop(send);
            if let Ok(close) = close {
                let _ = tokio::time::timeout(Duration::from_millis(500), sink.send(close)).await;
            }
            Err(())
        }
        result = &mut send => match result {
            Ok(()) => Ok(()),
            Err(_) => Err(()),
        }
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
