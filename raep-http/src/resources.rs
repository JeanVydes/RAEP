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
use serde_json::{json, Value};
use std::sync::Arc;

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
    match state
        .authorizer()
        .authorize(
            &identity.subject(),
            &raep_domain::Scope::new(format!("history.read@{session_id}"))
                .unwrap_or_else(|_| raep_domain::Scope::new("invalid").expect("bounded literal")),
        )
        .await
    {
        Ok(raep_ports::Authorization::Allowed) => {}
        Ok(raep_ports::Authorization::Denied { reason }) => {
            return error(StatusCode::FORBIDDEN, "FORBIDDEN", &reason)
        }
        Err(_) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "UNAVAILABLE",
                "the policy could not be evaluated",
            )
        }
    }
    let request = HistoryPageRequest {
        cursor: query
            .get("cursor")
            .and_then(|value| raep_types::Cursor::new(value.clone()).ok()),
        limit: query
            .get("limit")
            .and_then(|value| value.parse().ok())
            .unwrap_or(50),
        max_bytes: query.get("max_bytes").and_then(|value| value.parse().ok()),
        order: None,
        include_rewound: query
            .get("include_rewound")
            .is_some_and(|value| value == "true"),
    };
    let limits = state.server().config().limits.clone();
    let max_items = limits.max_history_page_items.unwrap_or(1000);
    let max_bytes = limits.max_history_page_bytes.unwrap_or(4 * 1024 * 1024);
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
    let mut history = state.server().runtime().history.take();
    let read = match history.as_mut() {
        Some(history) => Some(raep_ports::HistoryAccess::page(history, &session, &request).await),
        None => None,
    };
    state.server().runtime().history = history;
    match read {
        Some(Ok(outcome)) => match outcome {
            HistoryPageOutcome::Page { .. } | HistoryPageOutcome::EmptyPage { .. } => {
                (StatusCode::OK, Json(outcome)).into_response()
            }
            HistoryPageOutcome::StaleCursor | HistoryPageOutcome::ForeignCursor => error(
                StatusCode::CONFLICT,
                "INVALID_CURSOR",
                "the cursor does not apply",
            ),
            HistoryPageOutcome::ItemTooLarge { .. } => error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "INVALID_FRAME",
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
    match state
        .authorizer()
        .authorize(
            &identity.subject(),
            &raep_domain::Scope::new(format!("session.read@{session_id}"))
                .unwrap_or_else(|_| raep_domain::Scope::new("invalid").expect("bounded literal")),
        )
        .await
    {
        Ok(raep_ports::Authorization::Allowed) => {}
        Ok(raep_ports::Authorization::Denied { reason }) => {
            return error(StatusCode::FORBIDDEN, "FORBIDDEN", &reason)
        }
        Err(_) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "UNAVAILABLE",
                "the policy could not be evaluated",
            )
        }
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
    let configuration = state.server().runtime().configuration.take();
    let read = match configuration.as_ref() {
        Some(configuration) => {
            Some(raep_ports::Configuration::effective(configuration, &session).await)
        }
        None => None,
    };
    state.server().runtime().configuration = configuration;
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
    Json(body): Json<Value>,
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
    match state
        .authorizer()
        .authorize(
            &identity.subject(),
            &raep_domain::Scope::new(format!("session.configure@{session_id}"))
                .unwrap_or_else(|_| raep_domain::Scope::new("invalid").expect("bounded literal")),
        )
        .await
    {
        Ok(raep_ports::Authorization::Allowed) => {}
        Ok(raep_ports::Authorization::Denied { reason }) => {
            return error(StatusCode::FORBIDDEN, "FORBIDDEN", &reason)
        }
        Err(_) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "UNAVAILABLE",
                "the policy could not be evaluated",
            )
        }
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
    let change = raep_ports::ConfigurationChange {
        expected_revision: body.get("expected_revision").and_then(Value::as_u64),
        override_value: body.get("override").cloned().unwrap_or(Value::Null),
        apply_now: body
            .get("apply")
            .and_then(Value::as_str)
            .map(|apply| apply == "now")
            .unwrap_or(true),
    };
    let mut configuration = state.server().runtime().configuration.take();
    let applied = match configuration.as_mut() {
        Some(configuration) => {
            Some(raep_ports::Configuration::apply(configuration, &session, change).await)
        }
        None => None,
    };
    state.server().runtime().configuration = configuration;
    match applied {
        Some(Ok(raep_ports::ConfigurationOutcome::Applied { revision })) => (
            StatusCode::OK,
            Json(json!({"applied": true, "revision": revision})),
        )
            .into_response(),
        Some(Ok(raep_ports::ConfigurationOutcome::Deferred { revision })) => (
            StatusCode::ACCEPTED,
            Json(json!({"applied": false, "revision": revision})),
        )
            .into_response(),
        Some(Ok(raep_ports::ConfigurationOutcome::Conflict { current })) => (
            StatusCode::CONFLICT,
            Json(json!({"error": {"code": "SESSION_BUSY", "message": "stale revision", "current": current}})),
        )
            .into_response(),
        Some(Ok(raep_ports::ConfigurationOutcome::Unsupported { fields })) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"error": {"code": "UNKNOWN_TYPE", "message": "unsupported fields", "fields": fields}})),
        )
            .into_response(),
        Some(Ok(raep_ports::ConfigurationOutcome::Unauthorized { fields })) => (
            StatusCode::FORBIDDEN,
            Json(json!({"error": {"code": "FORBIDDEN", "message": "unauthorized fields", "fields": fields}})),
        )
            .into_response(),
        Some(Err(_)) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL",
            "the runtime failed to apply configuration",
        ),
        None => error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "UNKNOWN_TYPE",
            "this runtime does not expose configuration",
        ),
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
