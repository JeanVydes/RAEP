#![warn(missing_docs)]

//! Reusable RAEP client behavior, independent of any UI or application.
//!
//! The crate owns what every RAEP client must do the same way: correlate
//! requests with responses, distinguish carrier receipt from application
//! confirmation, ACK only confirmed contiguous events, detect gaps, deduplicate
//! redeliveries, bound its own memory, and resume after reconnect. It owns no
//! application state and no presentation.
//!
//! It is runtime-agnostic: a carrier hands it decoded envelopes, and it hands
//! back envelopes to send.

mod connection;
mod correlation;
mod delivery;

pub use connection::*;
pub use correlation::*;
pub use delivery::*;
