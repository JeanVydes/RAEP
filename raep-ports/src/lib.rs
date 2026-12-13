//! Hexagonal ports used by RAEP application services.
//!
//! Each private module owns one integration boundary. Import the contracts
//! from the crate root, for example `raep_ports::DurableSessionJournal`.

#![warn(missing_docs)]

use std::future::Future;
use std::pin::Pin;

/// A boxed asynchronous result that does not select a runtime.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

mod artifacts;
mod auth;
mod events;
mod journal;
mod runtime;
mod security;

pub use artifacts::*;
pub use auth::*;
pub use events::*;
pub use journal::*;
pub use runtime::*;
pub use security::*;
