//! Axum bindings for RAEP.
//!
//! The host owns the listener, TLS and deployment identity. This crate maps
//! HTTP carriers (WebSocket, SSE plus command POST) onto the shared protocol
//! state. Protocol semantics live in `raep-server`; this crate never
//! reimplements them per carrier.

#![warn(missing_docs)]

pub mod auth;
pub mod commands;
pub mod resources;
pub mod router;
pub mod sse;
pub mod state;
pub mod websocket;

pub use router::{reference_state, router, shared_state, WEBSOCKET_PROTOCOL};
pub use state::{Caller, SessionLocks, Shared, SharedState};
