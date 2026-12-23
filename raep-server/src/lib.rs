//! RAEP server. Agent logic belongs to the host, while protocol admission,
//! session attachment, replay and recovery use the same pipeline for all carriers.
#![warn(missing_docs)]

pub mod admission;
pub mod attachments;
pub mod delivery;
pub mod dispatch;
pub mod idempotency;
pub mod operations;
pub mod runtime;

mod attach;
mod bound;
mod bounds;
mod config;
mod connection;
mod control;
mod create_scopes;
mod delivery_authority;
mod delivery_dispatch;
mod effects;
mod error;
mod observations;
mod projection;
mod reads;
mod recovery;
mod request_policy;
mod reservation;
mod server;
mod session;
mod storage;
mod tasks;

pub(crate) use bounds::encoded_size;
pub use config::{AdmissionLimits, ConfigError, ConnectionLimits, ReplayLimits, ServerConfig};
pub use connection::{ConnectionContext, ConnectionError};
pub use create_scopes::{CreateScopeAdmin, CreateScopeError, Retirement};
pub use delivery_authority::InvocationDelivery;
pub use error::ServerError;
pub use operations::{OperationError, OperationRegistry};
pub use runtime::RuntimeBinding;
pub use server::ProtocolServer;
