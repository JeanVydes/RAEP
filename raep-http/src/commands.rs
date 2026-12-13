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
use raep_types::{Envelope, FrameType, StandardFrameType};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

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
            "PAYLOAD_TOO_LARGE",
            "the command exceeds the frame limit",
        );
    }
    let mut frame: Envelope<Value> = match serde_json::from_slice(&body) {
        Ok(frame) => frame,
        Err(error) => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_FRAME",
                &format!("the body is not a RAEP envelope: {error}"),
            )
        }
    };
    if matches!(
        frame.kind,
        FrameType::Standard(StandardFrameType::AuthRefresh)
    ) {
        let refresh = match serde_json::from_value::<raep_types::AuthRefresh>(frame.payload.clone())
        {
            Ok(refresh) if !refresh.token.is_empty() => refresh,
            _ => {
                return error_response(
                    StatusCode::BAD_REQUEST,
                    "INVALID_FRAME",
                    "AUTH_REFRESH requires a bearer token",
                )
            }
        };
        let identity = match tokio::time::timeout(
            Duration::from_secs(5),
            state.refresh_credential(&refresh.token),
        )
        .await
        {
            Ok(Ok(identity)) if !identity.is_expired(identity_now()) => identity,
            Ok(Ok(_)) | Ok(Err(_)) => {
                return error_response(
                    StatusCode::UNAUTHORIZED,
                    "UNAUTHENTICATED",
                    "the refreshed credential was rejected",
                )
            }
            Err(_) => {
                return error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "UNAVAILABLE",
                    "the authenticator did not respond in time",
                )
            }
        };
        let Some(expires_at) = identity.expires_at_millis() else {
            return error_response(
                StatusCode::UNAUTHORIZED,
                "UNAUTHENTICATED",
                "the refreshed credential has no expiry",
            );
        };
        let mut answer = Envelope::new(
            FrameType::Standard(StandardFrameType::AuthRefreshed),
            json!({"expires_at": expires_at}),
            identity_now(),
        );
        answer.reference = Some(frame.id.clone());
        answer.session_id = std::mem::take(&mut frame.session_id);
        return (StatusCode::OK, Json(answer)).into_response();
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
    // The session in the path is the addressed resource; a frame that names
    // another session is rejected, never merged into this one.
    let resource = if session_id == "new" {
        if frame.session_id.is_empty() {
            "new".to_owned()
        } else {
            frame.session_id.clone()
        }
    } else {
        session_id.clone()
    };
    if frame.session_id.is_empty()
        && session_id != "new"
        && matches!(
            frame.kind,
            FrameType::Standard(StandardFrameType::SessionAttach)
        )
    {
        return error_response(
            StatusCode::BAD_REQUEST,
            "INVALID_FRAME",
            "new sessions must be addressed through the /sessions/new route",
        );
    }
    if !frame.session_id.is_empty() && frame.session_id != resource {
        return error_response(
            StatusCode::BAD_REQUEST,
            "INVALID_FRAME",
            "the frame addresses a different session than the request path",
        );
    }
    let operation = operation_name(&frame);
    let authorization_resource = match operation_authorization_resource(&frame, &resource) {
        Some(resource) => resource,
        None => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_FRAME",
                "the operation has no valid authorization resource",
            )
        }
    };
    if let Err(response) =
        authorize_operation(&state, &identity, operation, &authorization_resource).await
    {
        return *response;
    }
    let caller = Authenticated {
        principal: identity.principal().clone(),
        expires_at_millis: identity.expires_at_millis(),
    };
    let is_attach = matches!(
        frame.kind,
        FrameType::Standard(StandardFrameType::SessionAttach)
    );
    let attachment_binding = match attachment_binding(&headers, !is_attach) {
        Ok(binding) => binding,
        Err(response) => return *response,
    };
    let attachment = attachment_binding.as_ref().map(|(id, _)| id);
    let attachment_generation = attachment_binding
        .as_ref()
        .map(|(_, generation)| *generation);
    // A bounded snapshot of the catalogue: the directory guard is released
    // before dispatch awaits, and the catalogue never changes under one frame.
    let result = match request_session(&state, &resource, &frame).await {
        Ok(mut handle) => {
            state
                .server()
                .dispatch(
                    &mut handle,
                    Request {
                        frame: &frame,
                        caller: &caller,
                        attachment,
                        attachment_generation,
                        mode: None,
                        now_millis,
                    },
                    None,
                )
                .await
        }
        Err(error) => Err(error),
    };
    match result {
        Ok(Outcome::Attached {
            session_id,
            attachment_id,
            mode,
            generation,
            created,
            last_seq,
        }) => (
            StatusCode::ACCEPTED,
            Json(json!({"accepted": true, "session_id": session_id, "attachment_id": attachment_id.as_str(), "generation": generation, "mode": mode, "created": created, "last_seq": last_seq})),
        )
            .into_response(),
        Ok(Outcome::Executed { outcome }) => operation_response(outcome, false),
        Ok(Outcome::Response { kind, payload }) => (
            StatusCode::OK,
            Json(json!({"type": kind, "payload": payload})),
        )
            .into_response(),
        Ok(Outcome::EventPublished { kind }) => (
            StatusCode::ACCEPTED,
            Json(json!({"accepted": true, "event": kind, "job_id": frame.payload.get("job_id")})),
        )
            .into_response(),
        Ok(Outcome::InFlight) => error_response(
            StatusCode::CONFLICT,
            "SESSION_BUSY",
            "the operation is still running",
        ),
        Ok(Outcome::Replayed { outcome: Some(outcome) }) => operation_response(outcome, true),
        Ok(Outcome::Replayed { outcome: None }) => server_error_response(&ServerError::OutcomeNotRetained),
        Ok(Outcome::Indeterminate) => error_response(
            StatusCode::CONFLICT,
            "IDEMPOTENCY_CONFLICT",
            "the operation's outcome is indeterminate; do not repeat it",
        ),
        Err(error) => server_error_response(&error),
    }
}

/// Reads the HTTP attachment authority supplied by the client.
///
/// Both values are required for commands after attachment. A missing pair is
/// allowed only while opening a new attachment.
pub(crate) fn attachment_binding(
    headers: &HeaderMap,
    required: bool,
) -> Result<Option<(AttachmentId, u64)>, Box<Response>> {
    let id = headers.get("x-raep-attachment-id");
    let generation = headers.get("x-raep-attachment-generation");
    match (id, generation) {
        (None, None) if !required => Ok(None),
        (Some(id), Some(generation)) => {
            let id = id
                .to_str()
                .ok()
                .and_then(|value| AttachmentId::new(value.to_owned()).ok())
                .ok_or_else(|| {
                    Box::new(error_response(
                        StatusCode::BAD_REQUEST,
                        "INVALID_FRAME",
                        "X-RAEP-Attachment-ID is invalid",
                    ))
                })?;
            let generation = generation
                .to_str()
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .filter(|value| *value > 0)
                .ok_or_else(|| {
                    Box::new(error_response(
                        StatusCode::BAD_REQUEST,
                        "INVALID_FRAME",
                        "X-RAEP-Attachment-Generation is invalid",
                    ))
                })?;
            Ok(Some((id, generation)))
        }
        _ => Err(Box::new(error_response(
            StatusCode::BAD_REQUEST,
            "ATTACHMENT_REQUIRED",
            "commands require both X-RAEP-Attachment-ID and X-RAEP-Attachment-Generation",
        ))),
    }
}

pub(crate) fn operation_response(outcome: raep_types::OperationResult, replayed: bool) -> Response {
    let status = match &outcome {
        raep_types::OperationResult::SessionConfiguration { result } => match result {
            raep_types::SessionConfigurationResult::Applied { .. } => StatusCode::OK,
            raep_types::SessionConfigurationResult::Deferred { .. } => StatusCode::ACCEPTED,
            raep_types::SessionConfigurationResult::Conflict { .. } => StatusCode::CONFLICT,
            raep_types::SessionConfigurationResult::Unsupported { .. } => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
            raep_types::SessionConfigurationResult::Unauthorized { .. } => StatusCode::FORBIDDEN,
        },
        raep_types::OperationResult::Rejected { code, .. } => match code.as_str() {
            "CAPABILITY_REQUIRED" | "UNKNOWN_TYPE" => StatusCode::UNPROCESSABLE_ENTITY,
            "FORBIDDEN" => StatusCode::FORBIDDEN,
            "UNAUTHENTICATED" => StatusCode::UNAUTHORIZED,
            "SESSION_BUSY" | "IDEMPOTENCY_CONFLICT" | "JOB_NOT_RUNNING" => StatusCode::CONFLICT,
            "JOB_NOT_FOUND" => StatusCode::NOT_FOUND,
            "UNAVAILABLE" => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        },
        _ => StatusCode::OK,
    };
    if let raep_types::OperationResult::Rejected {
        code,
        message,
        retryable,
    } = outcome
    {
        return (
            status,
            Json(json!({"accepted": false, "replayed": replayed, "error": {"code": code, "message": message, "retryable": retryable}})),
        )
            .into_response();
    }
    (
        status,
        Json(json!({"accepted": true, "outcome": raep_types::OperationResultPayload { result: outcome, replayed }})),
    )
        .into_response()
}

pub(crate) fn operation_name(frame: &Envelope<Value>) -> &str {
    match &frame.kind {
        FrameType::Standard(StandardFrameType::SessionAttach) => {
            let mode = frame.payload.get("mode").and_then(Value::as_str);
            match (frame.session_id.is_empty(), mode == Some("observer")) {
                (true, false) => "session.create.controller",
                (true, true) => "session.create.observer",
                (false, false) => "session.attach.controller",
                (false, true) => "session.attach.observer",
            }
        }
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

/// Returns the canonical resource component for authorization.
pub(crate) fn operation_authorization_resource(
    frame: &Envelope<Value>,
    addressed_resource: &str,
) -> Option<String> {
    if matches!(
        frame.kind,
        FrameType::Standard(StandardFrameType::SessionAttach)
    ) && frame.session_id.is_empty()
    {
        let agent_id = frame.payload.get("agent_id")?.as_str()?;
        if agent_id.trim().is_empty() {
            return None;
        }
        Some(format!("agent:{agent_id}"))
    } else {
        Some(addressed_resource.to_owned())
    }
}

/// Builds the canonical RFC scope and resource check used by both carriers.
pub(crate) fn operation_scope(operation: &str, resource: &str) -> Option<raep_domain::Scope> {
    if operation.is_empty()
        || operation.contains('@')
        || operation.chars().any(char::is_control)
        || resource.is_empty()
        || resource.contains('@')
        || resource.chars().any(char::is_control)
    {
        return None;
    }
    let name = match operation {
        "session.create.controller" | "session.attach.controller" => "session:control",
        "session.create.observer" | "session.attach.observer" => "session:attach",
        "session.detach" | "session.ack" | "session.observe" | "session.read" | "history.read"
        | "job.read" | "job.list" | "session:attach" => "session:attach",
        "session.manage" => "session:manage",
        "session.share" => "session:share",
        "session.export" => "session:export",
        "session.import" => "session:import",
        "session.fork" => "session:fork",
        "session.rewind" => "session:rewind",
        "execution.submit" | "execution.cancel" | "session.configure" | "job.cancel" => {
            "session:control"
        }
        // Runtime-defined operations inherit the controller's session grant;
        // descriptors remain metadata and do not create authority.
        _ => "session:control",
    };
    raep_domain::Scope::for_resource(name, resource).ok()
}

/// Returns every RFC scope required for one operation. Creation through
/// `SESSION_ATTACH` additionally requires `session:create` after the
/// controller or observer scope selected by its requested mode.
pub(crate) fn operation_scopes(operation: &str, resource: &str) -> Option<Vec<raep_domain::Scope>> {
    let mut scopes = vec![operation_scope(operation, resource)?];
    if operation.starts_with("session.create.") {
        scopes.push(raep_domain::Scope::for_resource("session:create", resource).ok()?);
    }
    Some(scopes)
}

/// Applies canonical per-operation authorization for every carrier.
pub(crate) async fn authorize_operation<A, U>(
    state: &SharedState<A, U>,
    identity: &crate::auth::Identity,
    operation: &str,
    resource: &str,
) -> Result<(), Box<Response>>
where
    A: raep_ports::Authorizer,
    U: raep_ports::Authenticator,
{
    let scopes = operation_scopes(operation, resource).ok_or_else(|| {
        Box::new(error_response(
            StatusCode::BAD_REQUEST,
            "INVALID_FRAME",
            "invalid operation or resource scope",
        ))
    })?;
    for scope in scopes {
        match state
            .authorizer()
            .authorize(&identity.subject(), &scope)
            .await
        {
            Ok(raep_ports::Authorization::Allowed) => {}
            Ok(raep_ports::Authorization::Denied { reason }) => {
                return Err(Box::new(error_response(
                    StatusCode::FORBIDDEN,
                    "FORBIDDEN",
                    &reason,
                )));
            }
            Err(_) => {
                return Err(Box::new(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "UNAVAILABLE",
                    "the policy could not be evaluated",
                )));
            }
        }
    }
    Ok(())
}

/// Looks a session up in the directory and releases the directory lock before
/// returning: the guard never spans an await.
pub async fn directory_session<A, U>(
    state: &SharedState<A, U>,
    session_id: &str,
) -> Result<raep_server::SessionHandle, ServerError> {
    state.server().open_session(session_id).await
}

/// Selects the existing session handle or an unregistered context for a
/// runtime-owned session creation request.
pub(crate) async fn request_session<A, U>(
    state: &SharedState<A, U>,
    resource: &str,
    frame: &Envelope<Value>,
) -> Result<raep_server::SessionHandle, ServerError> {
    if frame.session_id.is_empty()
        && matches!(
            frame.kind,
            FrameType::Standard(StandardFrameType::SessionAttach)
        )
    {
        state.server().new_session_context()
    } else {
        directory_session(state, resource).await
    }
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
        ServerError::NotAccepting | ServerError::Journal(_) => StatusCode::SERVICE_UNAVAILABLE,
        ServerError::SessionNotFound => StatusCode::NOT_FOUND,
        ServerError::SessionClosed => StatusCode::GONE,
        ServerError::TurnNotFound => StatusCode::NOT_FOUND,
        ServerError::JobNotFound => StatusCode::NOT_FOUND,
        ServerError::JobNotRunning => StatusCode::CONFLICT,
        ServerError::JobOutputExpired => StatusCode::GONE,
        ServerError::SessionLimit { .. } => StatusCode::SERVICE_UNAVAILABLE,
        ServerError::CapabilityRequired(_) => StatusCode::PRECONDITION_FAILED,
        ServerError::OperationHandlerMissing => StatusCode::PRECONDITION_FAILED,
        ServerError::Forbidden(_) | ServerError::NotAuthorizedAttachment => StatusCode::FORBIDDEN,
        ServerError::Unauthenticated | ServerError::Expired => StatusCode::UNAUTHORIZED,
        ServerError::OutcomeNotRetained => StatusCode::GONE,
        ServerError::Runtime(_) => StatusCode::INTERNAL_SERVER_ERROR,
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

#[cfg(test)]
mod authorization_scope_tests {
    use super::{operation_authorization_resource, operation_name, operation_scopes};
    use raep_types::{Envelope, FrameType, StandardFrameType};
    use serde_json::json;

    #[test]
    fn attach_authority_uses_requested_mode_and_creation_requires_both_scopes() {
        let mut attach = Envelope::new(
            FrameType::Standard(StandardFrameType::SessionAttach),
            json!({"agent_id":"demo", "mode":"controller"}),
            1,
        );
        let resource = operation_authorization_resource(&attach, "new").unwrap();
        assert_eq!(resource, "agent:demo");
        let scopes = operation_scopes(operation_name(&attach), &resource).unwrap();
        assert_eq!(scopes.len(), 2);
        assert_eq!(scopes[0].as_str(), "session:control");
        assert_eq!(scopes[1].as_str(), "session:create");

        attach.payload["mode"] = json!("observer");
        let scopes = operation_scopes(operation_name(&attach), &resource).unwrap();
        assert_eq!(scopes[0].as_str(), "session:attach");
        assert_eq!(scopes[1].as_str(), "session:create");
    }

    #[test]
    fn existing_session_attach_uses_control_for_controller_only() {
        let mut attach = Envelope::new(
            FrameType::Standard(StandardFrameType::SessionAttach),
            json!({"agent_id":"demo", "mode":"controller"}),
            1,
        );
        attach.session_id = "session-1".to_owned();
        let scopes = operation_scopes(operation_name(&attach), "session-1").unwrap();
        assert_eq!(scopes.len(), 1);
        assert_eq!(scopes[0].as_str(), "session:control");

        attach.payload["mode"] = json!("observer");
        let scopes = operation_scopes(operation_name(&attach), "session-1").unwrap();
        assert_eq!(scopes[0].as_str(), "session:attach");
    }
}
