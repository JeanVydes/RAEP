//! Public wire types for the Remote Agent Execution Protocol.
//!
//! The modules are organized by protocol responsibility; reexports preserve
//! a flat public API for callers that prefer it.

#![warn(missing_docs)]

/// Wire version implemented by this crate.
pub const WIRE_VERSION: &str = "1.0";

mod attach;
mod capabilities;
mod control;
mod descriptors;
mod envelope;
mod execution;
mod extensions;
mod handshake;
mod history;
mod ids;
mod input;
mod operations;
mod presentation;
mod relationships;
mod steering;
mod tools;
mod usage;

pub use attach::*;
pub use capabilities::*;
pub use control::*;
pub use descriptors::*;
pub use envelope::*;
pub use execution::*;
pub use extensions::*;
pub use handshake::*;
pub use history::*;
pub use ids::*;
pub use input::*;
pub use operations::*;
pub use presentation::*;
pub use relationships::*;
pub use steering::*;
pub use tools::*;
pub use usage::*;
