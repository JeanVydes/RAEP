#![warn(missing_docs)]

use thiserror::Error;

/// Errors raised by delivery primitives.
///
/// The variants are deliberately distinct: a truncated replay, a cursor from
/// the future and a broken sequence are different client outcomes, and the
/// protocol must not collapse them into one.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum DeliveryError {
    /// The complete wire envelope could not be serialized within the effective
    /// frame bound. No actual size is claimed after early termination.
    #[error("event at sequence {sequence} exceeds the {limit} byte frame limit")]
    FrameLimit {
        /// Uncommitted or recovered sequence.
        sequence: u64,
        /// Effective minimum of frame and retained byte limits.
        limit: usize,
    },
    /// Event metadata does not belong to this session and stream.
    #[error("position belongs to another stream")]
    WrongStream,
    /// A retained suffix failed to reach its header's high-water mark.
    #[error("retained suffix is incomplete")]
    IncompleteRecovery,
    /// A replay window cannot have zero capacity.
    #[error("replay capacity must be greater than zero")]
    InvalidCapacity,
    /// A retrieval limit cannot be zero.
    #[error("retrieval limit must be greater than zero")]
    InvalidLimit,
    /// The sequence stream has a hole.
    #[error("sequence {sequence} is not contiguous, expected {expected}")]
    NonContiguous {
        /// Sequence supplied by the caller.
        sequence: u64,
        /// Sequence the stream required next.
        expected: u64,
    },
    /// A sequence was not strictly greater than the last retained one.
    #[error("sequence {sequence} is not greater than {last}")]
    NonMonotonic {
        /// Sequence supplied by the caller.
        sequence: u64,
        /// Last sequence already retained.
        last: u64,
    },
    /// The requested sequence is older than the retained window.
    #[error("replay starts at {requested}, but the first retained sequence is {first}")]
    ReplayTruncated {
        /// First sequence requested by the client.
        requested: u64,
        /// First sequence still retained.
        first: u64,
    },
    /// The requested sequence is beyond the newest retained sequence.
    #[error("cursor {requested} is beyond the newest sequence {newest}")]
    CursorInFuture {
        /// Sequence requested by the client.
        requested: u64,
        /// Newest sequence the stream knows.
        newest: u64,
    },
    /// One item is larger than the negotiated byte budget.
    #[error("item at sequence {sequence} is {bytes} bytes, limit is {limit}")]
    ItemTooLarge {
        /// Sequence of the oversized item.
        sequence: u64,
        /// Size in bytes.
        bytes: usize,
        /// Negotiated byte limit.
        limit: usize,
    },
    /// The admission generation counter is exhausted.
    #[error("the admission generation counter is exhausted")]
    GenerationExhausted,
    /// The sequence space has no value left to allocate.
    ///
    /// It is distinct from [`Self::NonContiguous`]: exhaustion is the end of
    /// the `u64` sequence space, not a hole in the stream.
    #[error("the sequence space is exhausted")]
    SequenceExhausted,
    /// The idempotency registry is full of unsettled operations.
    ///
    /// Admission never exceeds the configured capacity: when no retained
    /// operation can be evicted safely, the new operation is refused.
    #[error("admission is saturated: all {capacity} retained operations are unsettled")]
    AdmissionSaturated {
        /// Configured registry capacity.
        capacity: usize,
    },
    /// More consumers than the configured bound tried to track the stream.
    #[error("at most {max} consumers can track one replay window")]
    ConsumerLimit {
        /// Configured maximum.
        max: usize,
    },
}
