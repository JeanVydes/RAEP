#![warn(missing_docs)]

//! HTTP session resources.
//!
//! Besides the event channel, a session exposes resource reads and management
//! mutations over HTTP. Each handler authenticates, authorizes the specific
//! operation on the specific session, and asks the runtime capability that
//! owns the data; it never invents an answer when the capability is absent.

use crate::commands::{identity_now, server_error_response};
use crate::state::SharedState;
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use raep_types::{HistoryPageOutcome, HistoryPageRequest};
use serde_json::json;
use std::sync::Arc;

/// Lists the runtime's registered operation descriptors.
///
/// Descriptors are public metadata, not authority. Every invocation still
/// passes through authentication, authorization and idempotent admission.
pub async fn operations<A, U>(State(state): State<Arc<SharedState<A, U>>>) -> Response
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    let descriptors: Vec<_> = state.server().operations().descriptors().cloned().collect();
    if descriptors.is_empty() {
        return error(
            StatusCode::PRECONDITION_FAILED,
            "CAPABILITY_REQUIRED",
            "this runtime has no registered operations",
        );
    }
    Json(descriptors).into_response()
}

/// Reads the current semantic presentation for a session resource.
pub async fn presentation<A, U>(
    State(state): State<Arc<SharedState<A, U>>>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    axum::extract::Query(query): axum::extract::Query<std::collections::BTreeMap<String, String>>,
) -> Response
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    let identity = match state
        .authenticate_header(
            headers
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
        )
        .await
    {
        Ok(identity) => identity,
        Err(_) => return unauthorized(),
    };
    if identity.is_expired(identity_now()) {
        return unauthorized();
    }
    for key in query.keys() {
        if key != "revision" {
            return error(
                StatusCode::BAD_REQUEST,
                "INVALID_FRAME",
                "unsupported presentation query parameter",
            );
        }
    }
    let known_revision = match query.get("revision") {
        Some(value) => match value.parse::<u64>() {
            Ok(revision) => Some(revision),
            Err(_) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "INVALID_FRAME",
                    "revision must be an unsigned integer",
                )
            }
        },
        None => None,
    };
    if let Err(response) =
        crate::commands::authorize_operation(&state, &identity, "session:attach", &session_id).await
    {
        return *response;
    }
    if let Err(error) = crate::commands::directory_session(&state, &session_id).await {
        return server_error_response(&error);
    }
    match state
        .server()
        .presentation_view(&session_id, known_revision)
        .await
    {
        Ok(Some(raep_types::ViewOutcome::Current { view })) => Json(view).into_response(),
        Ok(Some(raep_types::ViewOutcome::NotModified { revision })) => {
            let mut response = StatusCode::NOT_MODIFIED.into_response();
            if let Ok(value) = axum::http::HeaderValue::from_str(&format!("\"{revision}\"")) {
                response.headers_mut().insert(axum::http::header::ETAG, value);
            }
            response
        }
        Ok(Some(raep_types::ViewOutcome::NotFound)) => {
            error(StatusCode::NOT_FOUND, "SESSION_NOT_FOUND", "the resource has no presentation")
        }
        Ok(Some(raep_types::ViewOutcome::StaleRevision { oldest, current })) => (
            StatusCode::CONFLICT,
            Json(json!({"accepted": false, "error": {"code": "STALE_REVISION", "message": "the requested presentation revision is no longer retained", "details": {"oldest": oldest, "current": current}}})),
        )
            .into_response(),
        Ok(Some(raep_types::ViewOutcome::Unavailable { retryable })) => {
            let mut response = error(StatusCode::SERVICE_UNAVAILABLE, "UNAVAILABLE", "presentation is unavailable");
            if retryable {
                response.headers_mut().insert("retry-after", axum::http::HeaderValue::from_static("1"));
            }
            response
        }
        Ok(None) => error(StatusCode::PRECONDITION_FAILED, "CAPABILITY_REQUIRED", "this runtime does not expose semantic presentation"),
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL", "the runtime failed to read presentation"),
    }
}

/// Reads a bounded page of a session's history.
pub async fn history<A, U>(
    State(state): State<Arc<SharedState<A, U>>>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    axum::extract::Query(query): axum::extract::Query<std::collections::BTreeMap<String, String>>,
) -> Response
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    let identity = match state
        .authenticate_header(
            headers
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
        )
        .await
    {
        Ok(identity) => identity,
        Err(_) => return unauthorized(),
    };
    if identity.is_expired(identity_now()) {
        return unauthorized();
    }
    if let Err(response) =
        crate::commands::authorize_operation(&state, &identity, "history.read", &session_id).await
    {
        return *response;
    }
    let request = match history_request(&query) {
        Ok(request) => request,
        Err(message) => return error(StatusCode::BAD_REQUEST, "INVALID_FRAME", message),
    };
    let (max_items, max_bytes) = state.server().history_limits();
    if let Err(rejection) = request.validate(max_items, max_bytes) {
        return error(
            StatusCode::BAD_REQUEST,
            "INVALID_FRAME",
            &rejection.to_string(),
        );
    }
    let session = match raep_domain::EntityId::new(session_id.clone()) {
        Ok(session) => session,
        Err(_) => {
            return error(
                StatusCode::BAD_REQUEST,
                "INVALID_FRAME",
                "invalid session identifier",
            )
        }
    };
    if let Err(error) = crate::commands::directory_session(&state, &session_id).await {
        return server_error_response(&error);
    }
    let read = match state.server().history_page(&session, &request).await {
        Ok(Some(value)) => Some(Ok(value)),
        Ok(None) => None,
        Err(_) => Some(Err(())),
    };
    match read {
        Some(Ok(outcome)) => match outcome {
            HistoryPageOutcome::Page { ref items, .. } => {
                let byte_limit = request.max_bytes.unwrap_or(max_bytes);
                let item_count = u64::try_from(items.len()).unwrap_or(u64::MAX);
                if item_count > request.limit {
                    return error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "INTERNAL",
                        "the runtime exceeded the requested history item limit",
                    );
                }
                bounded_json_response(&outcome, byte_limit)
            }
            HistoryPageOutcome::EmptyPage { .. } => bounded_json_response(&outcome, max_bytes),
            HistoryPageOutcome::StaleCursor | HistoryPageOutcome::ForeignCursor => error(
                StatusCode::CONFLICT,
                "INVALID_CURSOR",
                "the cursor does not apply",
            ),
            HistoryPageOutcome::ItemTooLarge { .. } => error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "PAYLOAD_TOO_LARGE",
                "the item exceeds the byte limit",
            ),
            HistoryPageOutcome::ArchivedHistoryUnsupported => error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "UNKNOWN_TYPE",
                "archived history is not supported",
            ),
            HistoryPageOutcome::Unavailable { retryable } => {
                let mut response = error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "UNAVAILABLE",
                    "history is unavailable",
                );
                if retryable {
                    response
                        .headers_mut()
                        .insert("retry-after", axum::http::HeaderValue::from_static("1"));
                }
                response
            }
        },
        Some(Err(_)) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL",
            "the runtime failed to read history",
        ),
        None => error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "UNKNOWN_TYPE",
            "this runtime does not expose history",
        ),
    }
}

fn history_request(
    query: &std::collections::BTreeMap<String, String>,
) -> Result<HistoryPageRequest, &'static str> {
    for name in query.keys() {
        if !matches!(
            name.as_str(),
            "cursor" | "limit" | "max_bytes" | "order" | "include_rewound"
        ) {
            return Err("the history query contains an unsupported parameter");
        }
    }
    let cursor = match query.get("cursor") {
        Some(value) => Some(
            raep_types::Cursor::new(value.clone()).map_err(|_| "the history cursor is invalid")?,
        ),
        None => None,
    };
    let limit = parse_query_number(query, "limit")?.unwrap_or(50);
    let max_bytes = parse_query_number(query, "max_bytes")?;
    let order = match query.get("order").map(String::as_str) {
        None => None,
        Some("ascending") => Some(raep_types::PageOrder::Ascending),
        Some("descending") => Some(raep_types::PageOrder::Descending),
        Some(_) => return Err("the history order is invalid"),
    };
    let include_rewound = match query.get("include_rewound").map(String::as_str) {
        None => false,
        Some("true") => true,
        Some("false") => false,
        Some(_) => return Err("include_rewound must be true or false"),
    };
    Ok(HistoryPageRequest {
        cursor,
        limit,
        max_bytes,
        order,
        include_rewound,
    })
}

fn parse_query_number(
    query: &std::collections::BTreeMap<String, String>,
    name: &str,
) -> Result<Option<u64>, &'static str> {
    query
        .get(name)
        .map(|value| {
            value
                .parse::<u64>()
                .map_err(|_| "a numeric history parameter is invalid")
        })
        .transpose()
}

fn bounded_json_response<T: serde::Serialize>(value: &T, max_bytes: u64) -> Response {
    let limit = usize::try_from(max_bytes).unwrap_or(usize::MAX);
    let mut writer = BoundedJsonWriter {
        bytes: Vec::new(),
        limit,
    };
    if serde_json::to_writer(&mut writer, value).is_err() {
        return error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL",
            "the runtime returned a history page that exceeds its byte limit",
        );
    }
    match Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(writer.bytes))
    {
        Ok(response) => response,
        Err(_) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL",
            "the history response could not be constructed",
        ),
    }
}

struct BoundedJsonWriter {
    bytes: Vec<u8>,
    limit: usize,
}

impl std::io::Write for BoundedJsonWriter {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        let remaining = self.limit.saturating_sub(self.bytes.len());
        if buffer.len() > remaining {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "history response byte limit exceeded",
            ));
        }
        self.bytes.extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Reads a session's effective configuration.
pub async fn configuration<A, U>(
    State(state): State<Arc<SharedState<A, U>>>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
) -> Response
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    let identity = match state
        .authenticate_header(
            headers
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
        )
        .await
    {
        Ok(identity) => identity,
        Err(_) => return unauthorized(),
    };
    if identity.is_expired(identity_now()) {
        return unauthorized();
    }
    if let Err(response) =
        crate::commands::authorize_operation(&state, &identity, "session.read", &session_id).await
    {
        return *response;
    }
    let session = match raep_domain::EntityId::new(session_id.clone()) {
        Ok(session) => session,
        Err(_) => {
            return error(
                StatusCode::BAD_REQUEST,
                "INVALID_FRAME",
                "invalid session identifier",
            )
        }
    };
    if let Err(error) = crate::commands::directory_session(&state, &session_id).await {
        return server_error_response(&error);
    }
    let read = match state.server().effective_configuration(&session).await {
        Ok(Some(value)) => Some(Ok(value)),
        Ok(None) => None,
        Err(_) => Some(Err(())),
    };
    match read {
        Some(Ok(snapshot)) => (
            StatusCode::OK,
            Json(json!({"value": snapshot.value, "revision": snapshot.revision})),
        )
            .into_response(),
        Some(Err(_)) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL",
            "the runtime failed to read configuration",
        ),
        None => error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "UNKNOWN_TYPE",
            "this runtime does not expose configuration",
        ),
    }
}

/// Applies a conditional configuration change.
pub async fn configure<A, U>(
    State(state): State<Arc<SharedState<A, U>>>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    if body.len() > crate::commands::MAX_COMMAND_BYTES {
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "PAYLOAD_TOO_LARGE",
            "the configuration request exceeds the frame limit",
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
        Err(_) => return unauthorized(),
    };
    if identity.is_expired(identity_now()) {
        return unauthorized();
    }
    if let Err(response) =
        crate::commands::authorize_operation(&state, &identity, "session.configure", &session_id)
            .await
    {
        return *response;
    }
    if raep_domain::EntityId::new(session_id.clone()).is_err() {
        return error(
            StatusCode::BAD_REQUEST,
            "INVALID_FRAME",
            "invalid session identifier",
        );
    }
    let request: raep_types::SessionConfigure = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(_) => {
            return error(
                StatusCode::BAD_REQUEST,
                "INVALID_FRAME",
                "the configuration payload is invalid",
            )
        }
    };
    let attachment_binding = match crate::commands::attachment_binding(&headers, true) {
        Ok(Some(binding)) => binding,
        Ok(None) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "INTERNAL",
                "the attachment binding could not be resolved",
            )
        }
        Err(response) => return *response,
    };
    let operation_id = match headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
    {
        Some(value) => value,
        None => {
            return error(
                StatusCode::BAD_REQUEST,
                "INVALID_FRAME",
                "Idempotency-Key is required for configuration changes",
            )
        }
    };
    let id = match raep_types::FrameId::new(operation_id.to_owned()) {
        Ok(id) => id,
        Err(_) => {
            return error(
                StatusCode::BAD_REQUEST,
                "INVALID_FRAME",
                "Idempotency-Key is invalid",
            )
        }
    };
    let payload = match serde_json::to_value(request) {
        Ok(payload) => payload,
        Err(_) => {
            return error(
                StatusCode::BAD_REQUEST,
                "INVALID_FRAME",
                "the configuration payload could not be encoded",
            )
        }
    };
    let mut frame = raep_types::Envelope::new(
        raep_types::FrameType::Standard(raep_types::StandardFrameType::SessionConfigure),
        payload,
        identity_now(),
    );
    frame.id = id;
    frame.session_id = session_id.clone();
    let mut session = match state.server().open_session(&session_id).await {
        Ok(session) => session,
        Err(error) => return server_error_response(&error),
    };
    let caller = raep_server::dispatch::Authenticated {
        principal: identity.principal().clone(),
        expires_at_millis: identity.expires_at_millis(),
    };
    let result = state
        .server()
        .dispatch(
            &mut session,
            raep_server::dispatch::Request {
                frame: &frame,
                caller: &caller,
                attachment: Some(&attachment_binding.0),
                attachment_generation: Some(attachment_binding.1),
                mode: None,
                now_millis: identity_now(),
            },
            None,
        )
        .await;
    match result {
        Ok(raep_server::dispatch::Outcome::Executed { outcome }) => {
            crate::commands::operation_response(outcome, false)
        }
        Ok(raep_server::dispatch::Outcome::Response { kind, payload }) => (
            StatusCode::OK,
            Json(json!({"type": kind, "payload": payload})),
        )
            .into_response(),
        Ok(raep_server::dispatch::Outcome::EventPublished { .. }) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL",
            "this resource does not accept event-producing operations",
        ),
        Ok(raep_server::dispatch::Outcome::Replayed {
            outcome: Some(outcome),
        }) => crate::commands::operation_response(outcome, true),
        Ok(raep_server::dispatch::Outcome::Replayed { outcome: None }) => {
            server_error_response(&raep_server::ServerError::OutcomeNotRetained)
        }
        Ok(raep_server::dispatch::Outcome::InFlight) => {
            server_error_response(&raep_server::ServerError::OperationInFlight)
        }
        Ok(raep_server::dispatch::Outcome::Indeterminate) => error(
            StatusCode::CONFLICT,
            "IDEMPOTENCY_CONFLICT",
            "the configuration outcome is indeterminate; reconcile before retrying",
        ),
        Ok(raep_server::dispatch::Outcome::Attached { .. }) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL",
            "the configuration operation returned an attachment",
        ),
        Err(error) => server_error_response(&error),
    }
}

fn unauthorized() -> Response {
    error(
        StatusCode::UNAUTHORIZED,
        "UNAUTHENTICATED",
        "authentication is required",
    )
}

fn error(status: StatusCode, code: &str, message: &str) -> Response {
    let _ = server_error_response;
    (
        status,
        Json(json!({"error": {"code": code, "message": message}})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(items: &[(&str, &str)]) -> std::collections::BTreeMap<String, String> {
        items
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn absent_history_parameters_use_only_documented_defaults() {
        let request = history_request(&query(&[])).unwrap();
        assert_eq!(request.limit, 50);
        assert!(request.cursor.is_none());
        assert!(request.max_bytes.is_none());
        assert!(request.order.is_none());
        assert!(!request.include_rewound);
    }

    #[test]
    fn malformed_history_parameters_are_rejected_instead_of_defaulted() {
        for values in [
            query(&[("cursor", "")]),
            query(&[("limit", "many")]),
            query(&[("max_bytes", "large")]),
            query(&[("order", "sideways")]),
            query(&[("include_rewound", "yes")]),
            query(&[("unexpected", "1")]),
        ] {
            assert!(history_request(&values).is_err());
        }
    }

    #[test]
    fn a_runtime_history_page_cannot_exceed_the_configured_byte_bound() {
        let response = bounded_json_response(&json!({ "large": "payload" }), 4);
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}
