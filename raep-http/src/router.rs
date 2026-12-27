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
use raep_types::Domain;
use std::sync::Arc;

/// WebSocket subprotocol required by this wire version.
pub const WEBSOCKET_PROTOCOL: &str = "raep.v3";

/// All operations, resource reads and controls share the same command endpoint.
pub fn router<D, A, U>(state: Shared<D, A, U>) -> Router
where
    D: Domain,
    A: raep_ports::Authorizer<D::Resource> + Send + Sync + 'static,
    U: raep_ports::Authenticator + Send + Sync + 'static,
{
    let mut routes = Router::new()
        .route("/raep/v3/ws", get(websocket::upgrade::<D, A, U>))
        .route("/raep/v3/connection", delete(commands::release::<D, A, U>))
        .route("/raep/v3/info", get(commands::info::<D, A, U>))
        .route("/raep/v3/commands", post(commands::commands::<D, A, U>))
        .route(
            "/raep/v3/sessions/{session_id}/events",
            get(sse::events::<D, A, U>),
        );
    if state.cookie_sessions.is_some() {
        routes = routes.route(
            "/raep/v3/session",
            post(crate::cookie_session::create::<D, A, U>)
                .delete(crate::cookie_session::delete::<D, A, U>),
        );
    }
    routes
        .layer(DefaultBodyLimit::max(state.frame_bytes))
        .with_state(state)
}

/// Installs explicitly supplied authentication and authorization adapters.
pub fn shared_state<D, A, U>(
    server: ProtocolServer<D>,
    authorizer: A,
    authenticator: U,
    event_batch_limit: usize,
) -> Result<Shared<D, A, U>, &'static str>
where
    D: Domain,
    A: raep_ports::Authorizer<D::Resource>,
    U: raep_ports::Authenticator,
{
    Ok(Arc::new(SharedState::with_server(
        server,
        authorizer,
        authenticator,
        event_batch_limit,
    )?))
}

/// Explicit local test deployment. Never used as an authorization fallback.
pub fn reference_state<D, U>(
    server: ProtocolServer<D>,
    authenticator: U,
    event_batch_limit: usize,
) -> Result<Shared<D, AllowAll, U>, &'static str>
where
    D: Domain,
    U: raep_ports::Authenticator,
{
    shared_state(server, AllowAll, authenticator, event_batch_limit)
}
