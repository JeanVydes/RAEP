//! Versioned routes for two bindings of the same typed protocol.
use crate::{
    auth::AllowAll,
    commands, sse,
    state::{Shared, SharedState},
    websocket,
};
use axum::{
    extract::DefaultBodyLimit,
    routing::{delete, get, post},
    Router,
};
use raep_server::ProtocolServer;
use std::sync::Arc;

/// WebSocket subprotocol required by this wire version.
pub const WEBSOCKET_PROTOCOL: &str = "raep.v2";

/// All operations, resource reads and controls share the same command endpoint.
pub fn router<A, U>(state: Shared<A, U>) -> Router
where
    A: raep_ports::Authorizer + Send + Sync + 'static,
    U: raep_ports::Authenticator + Send + Sync + 'static,
{
    Router::new()
        .route("/raep/v2/ws", get(websocket::upgrade::<A, U>))
        .route("/raep/v2/connection", delete(commands::release::<A, U>))
        .route("/raep/v2/info", get(commands::info::<A, U>))
        .route("/raep/v2/commands", post(commands::commands::<A, U>))
        .route(
            "/raep/v2/sessions/{session_id}/events",
            get(sse::events::<A, U>),
        )
        .layer(DefaultBodyLimit::max(state.frame_bytes))
        .with_state(state)
}

/// Installs explicitly supplied authentication and authorization adapters.
pub fn shared_state<A: raep_ports::Authorizer, U: raep_ports::Authenticator>(
    server: ProtocolServer,
    authorizer: A,
    authenticator: U,
    event_batch_limit: usize,
) -> Result<Shared<A, U>, &'static str> {
    Ok(Arc::new(SharedState::with_server(
        server,
        authorizer,
        authenticator,
        event_batch_limit,
    )?))
}

/// Explicit local test deployment. Never used as an authorization fallback.
pub fn reference_state<U: raep_ports::Authenticator>(
    server: ProtocolServer,
    authenticator: U,
    event_batch_limit: usize,
) -> Result<Shared<AllowAll, U>, &'static str> {
    shared_state(server, AllowAll, authenticator, event_batch_limit)
}
