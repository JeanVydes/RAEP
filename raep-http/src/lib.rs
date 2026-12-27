//! Axum bindings for RAEP.
//!
//! The host owns the listener, TLS and deployment identity. This crate maps
//! HTTP carriers (WebSocket, SSE plus command POST) onto the shared protocol
//! state. Protocol semantics live in `raep-server`; this crate never
//! reimplements them per carrier.
//!
//! A POST negotiation reserves a connection slot for 30 seconds from issue,
//! or less if its credential expires first. Present the Welcome connection ID
//! with the same authenticated principal before this deadline. A lost Welcome
//! therefore cannot permanently occupy a slot: the next valid negotiation
//! reclaims expired entries before testing capacity. No timer task runs.
//! After first use, send authenticated DELETE on shutdown. Deploy a finite
//! credential lifetime or a host release policy for abandoned active clients.
//! WebSocket lifetime remains tied to the socket owner.

#![warn(missing_docs)]

pub mod auth;
mod commands;
pub mod cookie_auth;
mod cookie_session;
pub mod router;
pub mod sse;
pub mod state;
pub mod websocket;

pub use cookie_auth::{CookieSecurity, CookieSessionPolicy, DEFAULT_COOKIE_NAME};
pub use router::{reference_state, router, shared_state, WEBSOCKET_PROTOCOL};
pub use state::{Shared, SharedState};
