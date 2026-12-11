#![warn(missing_docs)]

//! HTTP command carrier.
//!
//! One envelope per request, authenticated and authorized here, executed by
//! the protocol server's single dispatch path. The handler never fabricates an
//! acceptance: a `202` means the operation was admitted and its outcome will
//! arrive on the session stream, and every other outcome carries its typed
//! error.

use crate::state::SharedState;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use raep_server::attachments::AttachmentId;
use raep_server::dispatch::{Authenticated, Outcome, Request};
use raep_server::ServerError;
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType};
use serde_json::{json, Value};
use std::sync::Arc;

/// Maximum inbound command body, in bytes.
pub const MAX_COMMAND_BYTES: usize = 1024 * 1024;

/// Handles one protocol command posted for a session.
pub async fn commands<A, U>(
    State(state): State<Arc<SharedState<A, U>>>,
    axum::extract::Path(session_id): axum::extract::Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    if body.len() > MAX_COMMAND_BYTES {
        return error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "INVALID_FRAME",
            "the command exceeds the frame limit",
        );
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
        Err(_) => {
            return error_response(
                StatusCode::UNAUTHORIZED,
                "UNAUTHENTICATED",
                "authentication is required",
            )
        }
    };
    let now_millis = identity_now();
    if identity.is_expired(now_millis) {
        return error_response(
            StatusCode::UNAUTHORIZED,
            "UNAUTHENTICATED",
            "the credential expired",
        );
    }
    let frame: Envelope<Value> = match serde_json::from_slice(&body) {
        Ok(frame) => frame,
        Err(error) => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_FRAME",
                &format!("the body is not a RAEP envelope: {error}"),
            )
        }
    };
    // The session in the path is the addressed resource; a frame that names
    // another session is rejected, never merged into this one.
    let resource = if session_id == "new" {
        frame.session_id.clone()
    } else {
        session_id.clone()
    };
    if !frame.session_id.is_empty() && frame.session_id != resource {
        return error_response(
            StatusCode::BAD_REQUEST,
            "INVALID_FRAME",
            "the frame addresses a different session than the request path",
        );
    }
    let operation = operation_name(&frame);
    match state
        .authorizer()
        .authorize(
            &identity.subject(),
            &raep_domain::Scope::new(format!("{operation}@{resource}"))
                .map_err(|_| raep_server::ServerError::InvalidFrame("invalid scope".to_owned()))
                .unwrap_or_else(|_| raep_domain::Scope::new("invalid").expect("bounded literal")),
        )
        .await
    {
        Ok(raep_ports::Authorization::Allowed) => {}
        Ok(raep_ports::Authorization::Denied { reason }) => {
            return error_response(StatusCode::FORBIDDEN, "FORBIDDEN", &reason)
        }
        Err(_) => {
            return error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "UNAVAILABLE",
                "the policy could not be evaluated",
            )
        }
    }
    let caller = Authenticated {
        principal: identity.principal().clone(),
        expires_at_millis: identity.expires_at_millis(),
    };
    // An HTTP command has no connection-scoped attachment: authority is
    // resolved from the controller the principal holds on the session.
    let attachment = None::<AttachmentId>;
    // A bounded snapshot of the catalogue: the directory guard is released
    // before dispatch awaits, and the catalogue never changes under one frame.
    let server_operations = state.server().operations().clone();
    let result = match directory_session(&state, &resource) {
        Ok(mut handle) => {
            handle
                .dispatch::<raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent>(
                    &server_operations,
                    Request {
                        frame: &frame,
                        caller: &caller,
                        attachment: attachment.as_ref(),
                        mode: Some(AttachMode::Controller),
                        now_millis,
                    },
                    None,
                )
                .await
        }
        Err(error) => Err(error),
    };
    // Bridge the session's own ordered stream into the observers' fanout. The
    // session is the ordering owner; the fanout never renumbers its events.
    if let Ok(Outcome::Executed { outcome }) = &result {
        if let Some(sequence) = outcome.get("seq").and_then(Value::as_u64) {
            if let Ok(handle) = state.server().session(&resource) {
                let session = handle.lock();
                if let Ok(events) = session.delivery().replay_after(sequence.saturating_sub(1)) {
                    for event in events
                        .into_iter()
                        .filter(|event| event.seq == Some(sequence))
                    {
                        state.publish(event);
                    }
                }
            }
        }
    }
    match result {
        Ok(Outcome::Accepted { last_seq }) => (
            StatusCode::ACCEPTED,
            Json(json!({"accepted": true, "last_seq": last_seq})),
        )
            .into_response(),
        Ok(Outcome::Executed { outcome }) => (
            StatusCode::OK,
            Json(json!({"accepted": true, "outcome": outcome})),
        )
            .into_response(),
        Ok(Outcome::InFlight) => error_response(
            StatusCode::CONFLICT,
            "SESSION_BUSY",
            "the operation is still running",
        ),
        Ok(Outcome::Replayed { outcome }) => (
            StatusCode::OK,
            Json(json!({"accepted": true, "replayed": true, "outcome": outcome})),
        )
            .into_response(),
        Ok(Outcome::Indeterminate) => error_response(
            StatusCode::CONFLICT,
            "IDEMPOTENCY_CONFLICT",
            "the operation's outcome is indeterminate; do not repeat it",
        ),
        Err(error) => server_error_response(&error),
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

/// Looks a session up in the directory and releases the directory lock before
/// returning: the guard never spans an await.
pub fn directory_session<A, U>(
    state: &SharedState<A, U>,
    session_id: &str,
) -> Result<raep_server::SessionHandle, ServerError> {
    state.server().session(session_id)
}

/// Maps a protocol failure onto its HTTP status and wire code.
pub fn server_error_response(error: &ServerError) -> Response {
    let status = match error {
        ServerError::InvalidFrame(_) | ServerError::InvalidState(_) | ServerError::Delivery(_) => {
            StatusCode::BAD_REQUEST
        }
        ServerError::UnsupportedVersion(_) => StatusCode::UPGRADE_REQUIRED,
        ServerError::UnsupportedOperation(_) => StatusCode::UNPROCESSABLE_ENTITY,
        ServerError::IdempotencyConflict => StatusCode::CONFLICT,
        ServerError::OperationInFlight => StatusCode::CONFLICT,
        ServerError::NotAccepting => StatusCode::SERVICE_UNAVAILABLE,
        ServerError::SessionNotFound => StatusCode::NOT_FOUND,
        ServerError::SessionLimit { .. } => StatusCode::SERVICE_UNAVAILABLE,
        ServerError::CapabilityRequired(_) => StatusCode::PRECONDITION_FAILED,
        ServerError::Forbidden(_) | ServerError::NotAuthorizedAttachment => StatusCode::FORBIDDEN,
        ServerError::Unauthenticated | ServerError::Expired => StatusCode::UNAUTHORIZED,
        ServerError::OutcomeNotRetained | ServerError::Runtime(_) => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    error_response(status, error.wire_code(), &error.to_string())
}

fn error_response(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(json!({"accepted": false, "error": {"code": code, "message": message}})),
    )
        .into_response()
}

/// Current Unix time in milliseconds.
pub fn identity_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(0)
}
