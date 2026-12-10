#![warn(missing_docs)]

//! Router composition.
//!
//! One router serves every carrier. Handlers own HTTP mechanics; protocol
//! semantics stay in `raep-server`, and runtime work stays behind
//! `raep-ports` capability contracts.

use crate::auth::{Authorizer, StaticAuthorizer};
use crate::sse;
use crate::state::SharedState;
use crate::websocket;
use axum::{
    extract::State,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// WebSocket subprotocol required by RAEP.
pub const WEBSOCKET_PROTOCOL: &str = "raep.v1";

/// Builds the RFC transport routes.
pub fn router<A>(state: Arc<SharedState<A>>) -> Router
where
    A: Authorizer + Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/raep/v1/ws", get(websocket::upgrade::<A>))
        .route("/raep/v1/info", get(info::<A>))
        .route("/raep/v1/health/live", get(health_live))
        .route(
            "/raep/v1/sessions/{session_id}/events",
            get(sse::events::<A>),
        )
        .route(
            "/raep/v1/sessions/{session_id}/commands",
            post(commands::<A>),
        )
        .with_state(state)
}

/// Creates HTTP state from an already configured protocol server.
///
/// # Errors
///
/// Returns an error when the fanout capacity is zero.
pub fn shared_state(
    server: raep_server::ProtocolServer,
    authorizer: StaticAuthorizer,
    event_capacity: usize,
) -> Result<Arc<SharedState<StaticAuthorizer>>, &'static str> {
    Ok(Arc::new(SharedState::new(
        server,
        authorizer,
        event_capacity,
    )?))
}

async fn info<A>(State(state): State<Arc<SharedState<A>>>) -> Json<Value>
where
    A: Authorizer + Clone + Send + Sync + 'static,
{
    Json(state.server().info())
}

async fn health_live() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn commands<A>(
    State(state): State<Arc<SharedState<A>>>,
    axum::extract::Path(session_id): axum::extract::Path<String>,
    Json(frame): Json<raep_types::Envelope<Value>>,
) -> axum::response::Response
where
    A: Authorizer + Clone + Send + Sync + 'static,
{
    use crate::auth::Decision;
    use axum::response::IntoResponse;

    // The session in the path is the addressed resource; a frame that names
    // another session is routed to it, never merged into this one.
    let resource = if session_id == "new" {
        frame.session_id.clone()
    } else {
        session_id.clone()
    };
    let principal = crate::state::Caller {
        identity: crate::auth::Identity::new(
            raep_ports::Principal {
                subject: "anonymous".to_owned(),
                tenant: None,
                claims: Value::Null,
            },
            None,
        ),
    };
    match state
        .authorizer()
        .authorize(&principal.identity, "command", &resource)
    {
        Ok(Decision::Allow) => {}
        Ok(Decision::Deny { reason }) => {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({"accepted": false, "error": {"code": "FORBIDDEN", "message": reason}})),
            )
                .into_response();
        }
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"accepted": false, "error": {"code": "UNAVAILABLE", "message": "policy could not be evaluated"}})),
            )
                .into_response();
        }
    }
    // One short critical section: nothing is held across I/O or awaits.
    let response = {
        let mut server = state.server();
        server
            .session(&resource)
            .map(|delivery| delivery.high_water())
            .map_err(|error| error.to_string())
    };
    match response {
        Ok(high_water) => (
            StatusCode::ACCEPTED,
            Json(json!({"accepted": true, "last_seq": high_water})),
        )
            .into_response(),
        Err(error) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"accepted": false, "error": {"code": "INVALID_FRAME", "message": error}})),
        )
            .into_response(),
    }
}
