#![warn(missing_docs)]

//! Reusable RAEP client behavior, independent of any UI or application.
//!
//! The crate owns what every RAEP client must do the same way: correlate
//! requests with responses, track the session's sequence, detect gaps,
//! deduplicate redelivered events, bound its own memory and decide what a
//! reconnect needs. It owns no application state and no presentation.
//!
//! It is runtime-agnostic: a carrier hands it decoded envelopes, and it hands
//! back envelopes to send.

mod connection;
mod correlation;
mod delivery;

pub use connection::*;
pub use correlation::*;
pub use delivery::*;
