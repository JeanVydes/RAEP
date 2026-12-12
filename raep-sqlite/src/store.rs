use crate::schema;
use crate::SqliteAdapterError;
use raep_ports::Clock;
use std::fmt;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_rusqlite::Connection;

/// Hard bounds applied by one SQLite adapter.
#[derive(Clone, Debug)]
pub struct SqliteLimits {
    /// Maximum distinct session/resource rows in journal state and leases.
    pub max_sessions: NonZeroUsize,
    /// Maximum retained event rows per session. High-water marks are not evicted.
    pub max_entries_per_session: NonZeroUsize,
    /// Maximum retained idempotency records per session resource.
    pub max_operation_entries_per_session: NonZeroUsize,
    /// Maximum encoded JSON bytes in one journal envelope.
    pub max_entry_bytes: NonZeroUsize,
    /// Maximum entries in one atomic append batch.
    pub max_batch_entries: NonZeroUsize,
    /// Maximum encoded bytes in one atomic append batch.
    pub max_batch_bytes: NonZeroUsize,
    /// Maximum rows scanned for one replay page.
    pub max_page_items: NonZeroUsize,
    /// Maximum bytes returned by one replay page.
    pub max_page_bytes: NonZeroUsize,
    /// Maximum wait for another SQLite writer before returning `SQLITE_BUSY`.
    pub busy_timeout: Duration,
}

impl Default for SqliteLimits {
    fn default() -> Self {
        Self {
            max_sessions: NonZeroUsize::new(10_000).unwrap_or(NonZeroUsize::MIN),
            max_entries_per_session: NonZeroUsize::new(10_000).unwrap_or(NonZeroUsize::MIN),
            max_operation_entries_per_session: NonZeroUsize::new(10_000)
                .unwrap_or(NonZeroUsize::MIN),
            max_entry_bytes: NonZeroUsize::new(1024 * 1024).unwrap_or(NonZeroUsize::MIN),
            max_batch_entries: NonZeroUsize::new(1_000).unwrap_or(NonZeroUsize::MIN),
            max_batch_bytes: NonZeroUsize::new(4 * 1024 * 1024).unwrap_or(NonZeroUsize::MIN),
            max_page_items: NonZeroUsize::new(1_000).unwrap_or(NonZeroUsize::MIN),
            max_page_bytes: NonZeroUsize::new(4 * 1024 * 1024).unwrap_or(NonZeroUsize::MIN),
            busy_timeout: Duration::from_secs(5),
        }
    }
}

/// SQLite database handle implementing the journal and ownership ports.
///
/// Each handle owns a worker thread; operations are serialized on that
/// connection without blocking an async executor thread. The same database
/// file may be opened by other handles or processes. SQLite transactions
/// serialize writers and protect token fencing across those handles.
pub struct SqliteStore {
    pub(crate) connection: Connection,
    pub(crate) limits: SqliteLimits,
    pub(crate) clock: Arc<dyn Clock + Send + Sync>,
}

impl fmt::Debug for SqliteStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SqliteStore")
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl SqliteStore {
    /// Opens or creates a local SQLite database using the supplied bounds and
    /// the system Unix clock for ownership lease expiry.
    ///
    /// The database uses WAL mode and `synchronous=FULL`; a successful append
    /// future resolves only after SQLite reports the transaction committed.
    /// # Errors
    /// Returns a typed database error when WAL/FULL is unavailable or the
    /// schema version is newer than this adapter supports.
    pub async fn open(
        path: impl AsRef<Path>,
        limits: SqliteLimits,
    ) -> Result<Self, SqliteAdapterError> {
        Self::open_with_clock(path, limits, Arc::new(WallClock)).await
    }

    /// Opens a database with an injected clock for deterministic lease tests
    /// and deployments with an existing wall-clock authority.
    ///
    /// The clock must return Unix epoch milliseconds. Lease expiry is
    /// evaluated when the SQLite transaction runs.
    /// # Errors
    /// Returns a typed database error when WAL/FULL is unavailable or the
    /// schema version is newer than this adapter supports.
    pub async fn open_with_clock(
        path: impl AsRef<Path>,
        limits: SqliteLimits,
        clock: Arc<dyn Clock + Send + Sync>,
    ) -> Result<Self, SqliteAdapterError> {
        let connection = Connection::open(path).await?;
        let timeout = limits.busy_timeout;
        let configuration = connection
            .call(move |database| schema::configure(database, timeout))
            .await?;
        if !configuration.journal_mode.eq_ignore_ascii_case("wal") {
            return Err(SqliteAdapterError::UnsupportedJournalMode {
                found: configuration.journal_mode,
            });
        }
        if configuration.synchronous != 2 {
            return Err(SqliteAdapterError::UnsupportedSynchronous {
                found: configuration.synchronous,
            });
        }
        if configuration.version > schema::SCHEMA_VERSION {
            return Err(SqliteAdapterError::UnsupportedSchema {
                found: configuration.version,
                supported: schema::SCHEMA_VERSION,
            });
        }
        connection
            .call(move |database| schema::initialize(database, configuration.version))
            .await?;
        Ok(Self {
            connection,
            limits,
            clock,
        })
    }

    /// Closes the SQLite connection and waits for its worker to finish.
    ///
    /// Use this when a deployment needs a completed close boundary before
    /// reopening the same database, such as a restart handoff.
    /// # Errors
    /// Returns a typed database error if SQLite cannot close the connection.
    pub async fn close(self) -> Result<(), SqliteAdapterError> {
        self.connection
            .close()
            .await
            .map_err(SqliteAdapterError::Connection)
    }
}

#[derive(Debug)]
struct WallClock;

impl Clock for WallClock {
    fn now_millis(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or(0)
    }
}
