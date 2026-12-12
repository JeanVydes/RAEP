use raep_ports::JournalError;
use thiserror::Error;

/// Failure returned by the SQLite journal and ownership adapters.
#[derive(Debug, Error)]
pub enum SqliteAdapterError {
    /// Opening the SQLite database file failed.
    #[error("could not open SQLite database: {0}")]
    Open(#[from] tokio_rusqlite::rusqlite::Error),
    /// SQLite worker or database operation failed.
    #[error("SQLite operation failed: {0}")]
    Connection(#[from] tokio_rusqlite::Error<tokio_rusqlite::rusqlite::Error>),
    /// The journal port rejected an append or replay operation.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// An identifier is empty, too long or contains a control character.
    #[error("identifier must contain 1 to 128 non-control characters")]
    InvalidIdentifier,
    /// A serialized journal envelope exceeds its configured entry bound.
    #[error("journal entry is {bytes} bytes; the limit is {max_bytes}")]
    EntryTooLarge {
        /// Encoded byte count.
        bytes: usize,
        /// Configured maximum byte count.
        max_bytes: usize,
    },
    /// An append exceeds its configured item or aggregate byte bound.
    #[error("append batch exceeds configured bounds")]
    BatchTooLarge,
    /// A batch spans sessions but the journal port supplies only one fencing token.
    #[error("one fencing token cannot authorize an append batch for multiple sessions")]
    CrossSessionBatch,
    /// The append would exceed the configured distinct session bound.
    #[error("SQLite adapter session capacity ({max}) is exhausted")]
    SessionLimit {
        /// Configured maximum number of distinct sessions/resources.
        max: usize,
    },
    /// A stored sequence or fencing token has no representable successor.
    #[error("SQLite sequence or fencing token space is exhausted")]
    SequenceExhausted,
    /// The database contains an invalid encoded value.
    #[error("corrupt SQLite value in {field}")]
    CorruptValue {
        /// Name of the field that failed decoding.
        field: &'static str,
    },
    /// The database schema is newer than this adapter supports.
    #[error("SQLite schema version {found} is newer than supported version {supported}")]
    UnsupportedSchema {
        /// Version reported by the database.
        found: i64,
        /// Maximum schema version understood by this adapter.
        supported: i64,
    },
    /// SQLite did not accept WAL mode for this database file.
    #[error("SQLite journal mode must be WAL, got {found}")]
    UnsupportedJournalMode {
        /// Actual journal mode reported by SQLite.
        found: String,
    },
    /// SQLite did not accept FULL synchronous commit mode.
    #[error("SQLite synchronous setting must be FULL (2), got {found}")]
    UnsupportedSynchronous {
        /// Numeric synchronous mode reported by SQLite.
        found: i64,
    },
    /// A stored envelope is not valid JSON.
    #[error("corrupt journal envelope at {session}:{sequence}: {source}")]
    CorruptEnvelope {
        /// Session containing the bad envelope.
        session: String,
        /// Sequence containing the bad envelope.
        sequence: u64,
        /// JSON decoding error.
        #[source]
        source: serde_json::Error,
    },
    /// Serializing a journal envelope failed before the transaction began.
    #[error("could not encode journal envelope at {session}:{sequence}: {source}")]
    EncodeEnvelope {
        /// Session containing the envelope.
        session: String,
        /// Sequence assigned to the envelope.
        sequence: u64,
        /// JSON encoding error.
        #[source]
        source: serde_json::Error,
    },
    /// A lease held by another owner has not expired.
    #[error("lease held by {owner} until {expires_at_millis}")]
    LeaseHeld {
        /// Current lease owner.
        owner: String,
        /// Current lease expiry in Unix milliseconds.
        expires_at_millis: i64,
    },
    /// A lease duration must be positive.
    #[error("lease ttl must be positive, got {ttl_millis}")]
    InvalidTtl {
        /// Requested TTL in milliseconds.
        ttl_millis: i64,
    },
    /// The lease expiry does not fit the Unix-millisecond timeline.
    #[error("lease deadline overflows the Unix-millisecond timeline")]
    DeadlineOverflow,
    /// Durable idempotency retention is full of unfinished operations.
    #[error("durable idempotency capacity ({max}) is exhausted by in-flight operations")]
    IdempotencyCapacity {
        /// Maximum retained records for the resource.
        max: usize,
    },
    /// The stored operation is missing or no longer reserved for settlement.
    #[error("durable operation is not reserved for settlement")]
    OperationNotReserved,
    /// A persisted operation outcome is invalid JSON.
    #[error("corrupt durable operation outcome: {0}")]
    CorruptOperationOutcome(#[source] serde_json::Error),
    /// A durable operation outcome exceeds the configured record byte bound.
    #[error("durable operation outcome is {bytes} bytes; the limit is {max_bytes}")]
    OperationOutcomeTooLarge {
        /// Encoded byte count.
        bytes: usize,
        /// Configured maximum byte count.
        max_bytes: usize,
    },
    /// An accepted execution event lacks its internal principal binding.
    #[error("accepted execution journal entry has no operation principal")]
    MissingExecutionPrincipal,
}
