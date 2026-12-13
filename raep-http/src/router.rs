#![warn(missing_docs)]

//! Router composition.
//!
//! One router serves every carrier. Handlers own HTTP mechanics; protocol
//! semantics stay in `raep-server`, and runtime work stays behind
//! `raep-ports` capability contracts.

use crate::auth::AllowAll;
use crate::commands;
use crate::sse;
use crate::state::SharedState;
use crate::websocket;
use axum::{
    extract::State,
    routing::{get, post},
    Json, Router,
};
use serde_json::Value;
use std::sync::Arc;

/// WebSocket subprotocol required by RAEP.
pub const WEBSOCKET_PROTOCOL: &str = "raep.v1";

/// Builds the RFC transport routes.
pub fn router<A, U>(state: Arc<SharedState<A, U>>) -> Router
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/raep/v1/ws", get(websocket::upgrade::<A, U>))
        .route("/raep/v1/info", get(info::<A, U>))
        .route(
            "/raep/v1/operations",
            get(crate::resources::operations::<A, U>),
        )
        .route("/raep/v1/health/live", get(health_live))
        .route(
            "/raep/v1/sessions/{session_id}/events",
            get(sse::events::<A, U>),
        )
        .route(
            "/raep/v1/sessions/{session_id}/commands",
            post(commands::commands::<A, U>),
        )
        .route(
            "/raep/v1/sessions/{session_id}/history",
            get(crate::resources::history::<A, U>),
        )
        .route(
            "/raep/v1/sessions/{session_id}/presentation",
            get(crate::resources::presentation::<A, U>),
        )
        .route(
            "/raep/v1/sessions/{session_id}/configuration",
            get(crate::resources::configuration::<A, U>).post(crate::resources::configure::<A, U>),
        )
        .with_state(state)
}

/// Creates HTTP state from an already configured protocol server, an
/// authorizer and a mandatory authenticator.
///
/// # Errors
///
/// Returns an error when the replay batch limit is zero.
pub fn shared_state<A, U, S>(
    server: S,
    authorizer: A,
    authenticator: U,
    event_batch_limit: usize,
) -> Result<Arc<SharedState<A, U>>, &'static str>
where
    A: raep_ports::Authorizer,
    U: raep_ports::Authenticator,
    S: raep_server::CarrierProtocolServer + 'static,
{
    Ok(Arc::new(SharedState::with_server(
        server,
        authorizer,
        authenticator,
        event_batch_limit,
    )?))
}

/// Creates HTTP state for a local reference deployment: an explicit
/// authenticator with an allow-all authorizer.
///
/// # Errors
///
/// Returns an error when the replay batch limit is zero.
pub fn reference_state<U, S>(
    server: S,
    authenticator: U,
    event_batch_limit: usize,
) -> Result<Arc<SharedState<AllowAll, U>>, &'static str>
where
    U: raep_ports::Authenticator,
    S: raep_server::CarrierProtocolServer + 'static,
{
    shared_state(server, AllowAll, authenticator, event_batch_limit)
}

async fn info<A, U>(State(state): State<Arc<SharedState<A, U>>>) -> Json<Value>
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    Json(state.server().info())
}

async fn health_live() -> axum::http::StatusCode {
    axum::http::StatusCode::NO_CONTENT
}
