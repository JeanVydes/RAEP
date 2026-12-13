use crate::ConnectError;
/// Errors raised by client-side delivery handling.
#[derive(Debug, thiserror::Error, Eq, PartialEq)]
pub enum ClientError {
    /// A bound must be positive.
    #[error("the configured capacity must be positive")]
    InvalidCapacity,
    /// The stream skipped sequences.
    #[error("the stream skipped from {after} to {next}")]
    Gap {
        /// Last sequence the client held.
        after: u64,
        /// Sequence that arrived next.
        next: u64,
    },
    /// A sequence arrived twice with different content.
    #[error("sequence {sequence} was redelivered with different content")]
    ConflictingDuplicate {
        /// The repeated sequence.
        sequence: u64,
    },
    /// The server replaced the stream; local state must be rebuilt.
    #[error("the event stream was replaced")]
    StreamReplaced,
    /// Replay no longer holds the needed events.
    #[error("replay is no longer available; rebuild from a snapshot")]
    ReplayExpired,
    /// The stream generation counter is exhausted; the client must reconnect
    /// from a snapshot instead of reusing a generation.
    #[error("the stream generation counter is exhausted")]
    GenerationExhausted,
    /// The application attempted to confirm a sequence not yet received.
    #[error("cannot confirm sequence {requested}; received cursor is {received}")]
    ConfirmationAhead {
        /// Sequence requested by the application.
        requested: u64,
        /// Last contiguous sequence received.
        received: u64,
    },
    /// The application attempted to confirm past an unconfirmed sequence.
    #[error("cannot confirm sequence {requested}; next contiguous confirmation is {expected}")]
    ConfirmationGap {
        /// Sequence requested by the application.
        requested: u64,
        /// Next sequence that can be confirmed.
        expected: u64,
    },
    /// The application tried to confirm a frame that was not delivered.
    #[error("the sequence is not pending application confirmation")]
    NotPendingConfirmation,
    /// The client must process or confirm pending events before receiving more.
    #[error("the application confirmation window is full")]
    ConfirmationBackpressure,
    /// A snapshot attempted to move the sequence cursor backwards.
    #[error("snapshot cursor {requested} is older than confirmed cursor {confirmed}")]
    CursorRegression {
        /// Sequence represented by the supplied snapshot.
        requested: u64,
        /// Current application-confirmed sequence.
        confirmed: u64,
    },
    /// A connection is shut down or not ready for I/O.
    #[error("the client has no open carrier")]
    NotConnected,
    /// The client was permanently shut down and cannot reconnect.
    #[error("the client has been shut down")]
    Shutdown,
    /// Every correlation slot is occupied by an unanswered request.
    #[error("all {capacity} pending request slots are in use")]
    CorrelationFull {
        /// The configured bound.
        capacity: usize,
    },

    /// A pending frame identifier cannot be reused.
    #[error("duplicate request identity")]
    DuplicateRequest,
    /// A peer sent an invalid direction, answer, or stream binding.
    #[error("unexpected RAEP message or inconsistent correlation")]
    Protocol,
    /// The request requires a currently negotiated option.
    #[error("optional capability is not negotiated")]
    CapabilityRequired,
    /// The target does not match the active attachment.
    #[error("attachment absent or incompatible")]
    Attachment,
    /// Ambiguous requests must be reconciled before replacing another generation.
    #[error("unresolved invocation window is full")]
    RecoveryFull,
    /// The exact same contract was not proven safe for a retry.
    #[error("require host reconciliation, not replay of this request")]
    Reconcile,
}
/// Failure while replacing a connection and resuming a session.
#[derive(Debug, thiserror::Error)]
pub enum ReconnectError<E: std::error::Error> {
    /// The new carrier failed handshake negotiation.
    #[error(transparent)]
    Connect(#[from] ConnectError<E>),
    /// Client recovery state could not be advanced safely.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// The resume attachment could not be sent.
    #[error(transparent)]
    Send(#[from] SendError<E>),
    /// The old carrier could not be closed; it remains available for a retry.
    #[error("previous carrier shutdown failed: {0}")]
    PreviousCarrier(E),
}

/// Failure while closing a carrier.
#[derive(Debug, thiserror::Error)]
pub enum ShutdownError<E: std::error::Error> {
    /// The carrier did not complete shutdown; calling shutdown again is safe.
    #[error("carrier shutdown failed: {0}")]
    Carrier(E),
}

/// Errors from [`crate::Client::send`].
#[derive(Debug, thiserror::Error)]
pub enum SendError<E: std::error::Error> {
    /// The carrier failed.
    #[error("carrier failed: {0}")]
    Carrier(E),
    /// Correlation bookkeeping failed.
    #[error(transparent)]
    Client(#[from] ClientError),
}

/// Errors from [`crate::Client::receive`].
#[derive(Debug, thiserror::Error)]
pub enum NextError<E: std::error::Error> {
    /// The carrier failed.
    #[error("carrier failed: {0}")]
    Carrier(E),
    /// Delivery handling failed.
    #[error(transparent)]
    Client(#[from] ClientError),
}
