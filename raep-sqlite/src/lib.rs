#![warn(missing_docs)]

//! Durable SQLite adapters for RAEP's journal and server ownership ports.
//!
//! [`SqliteStore`] implements [`raep_ports::JournalStore`] and
//! [`raep_ports::OwnershipPort`] over one SQLite database. Journal appends and
//! lease transitions use immediate transactions. The adapter uses SQLite WAL
//! mode with `synchronous=FULL`; a successful append is committed before its
//! future resolves, subject to the local filesystem and SQLite VFS honoring
//! synchronization requests.
//!
//! This crate persists journal entries, high-water marks, fencing tokens,
//! ownership leases, bounded idempotency outcomes and an index of executions
//! accepted without terminal observations. Unfinished operations become
//! indeterminate when a new fenced owner recovers the resource. It does not
//! persist session aggregates, active executions, attachment authority or
//! runtime state, and does not make a deployment's complete session lifecycle
//! durable. WAL should be used on a local filesystem; this adapter does not
//! provide distributed consensus.
//!
//! Every database handle owns one SQLite worker thread through
//! `tokio-rusqlite`. Operations on that handle are serialized by the worker;
//! separate handles/processes coordinate through SQLite transactions. Storage
//! and replay limits are explicit in [`SqliteLimits`].

mod error;
mod idempotency;
mod journal;
mod ownership;
mod schema;
mod store;

pub use error::SqliteAdapterError;
pub use store::{SqliteLimits, SqliteStore};
