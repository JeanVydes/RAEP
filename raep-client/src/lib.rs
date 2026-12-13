//! Typed, executor-independent RAEP consumer. One client owns a single
//! attachment and the only reader of its carrier. Use independent clients for
//! concurrent streams. Request responses, observation delivery and application
//! confirmation are independent. Never infer execution completion from an ACK.
//!
//! The carrier enforces frame size and I/O deadlines; the client bounds the
//! number of retained events, pending requests and unresolved effects.
#![warn(missing_docs)]
mod assembly;
mod connection;
mod correlation;
mod delivery;
mod errors;
mod presentation;
mod receive;
mod recovery;
pub use assembly::*;
pub use connection::*;
pub use correlation::*;
pub use delivery::*;
pub use errors::*;
pub use presentation::*;
pub use recovery::*;
