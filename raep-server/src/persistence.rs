//! Compatibility-free names for backend-neutral persistence ports.
//!
//! Implementations are supplied by the host and installed directly. RAEP
//! contains no production storage adapter.

pub use raep_ports::{DurableSessionJournal, JournalRecovery};
