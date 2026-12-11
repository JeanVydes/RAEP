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
/// Returns an error when the fanout capacity is zero.
pub fn shared_state<A, U>(
    server: raep_server::ProtocolServer,
    authorizer: A,
    authenticator: U,
    event_capacity: usize,
) -> Result<Arc<SharedState<A, U>>, &'static str>
where
    A: raep_ports::Authorizer,
    U: raep_ports::Authenticator,
{
    Ok(Arc::new(SharedState::new(
        server,
        authorizer,
        authenticator,
        event_capacity,
    )?))
}

/// Creates HTTP state for a local reference deployment: an explicit
/// authenticator with an allow-all authorizer.
///
/// # Errors
///
/// Returns an error when the fanout capacity is zero.
pub fn reference_state<U>(
    server: raep_server::ProtocolServer,
    authenticator: U,
    event_capacity: usize,
) -> Result<Arc<SharedState<AllowAll, U>>, &'static str>
where
    U: raep_ports::Authenticator,
{
    shared_state(server, AllowAll, authenticator, event_capacity)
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
