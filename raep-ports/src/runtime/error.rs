use std::fmt;

/// Authorized state of an unavailable retained result.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum RetainedResultState {
    /// Execution has not settled.
    Pending,
    /// The result lifetime elapsed.
    Expired,
    /// Execution failed.
    Failed,
    /// Execution was cancelled.
    Cancelled,
    /// The outcome could not be established.
    Indeterminate,
    /// This operation did not retain a result.
    NotRetained,
}

/// The transport-neutral result of a runtime capability call.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum RuntimeError {
    /// An authorized retained result is currently unavailable.
    ResultUnavailable {
        /// The authoritative result state.
        state: RetainedResultState,
    },
    /// The runtime does not implement the requested capability.
    Unsupported,
    /// An identifier was empty or too long.
    InvalidIdentifier,
    /// The resource does not exist, or is not visible to this caller.
    NotFound,
    /// The runtime state does not accept the operation now.
    Conflict {
        /// Stable machine-readable reason.
        reason: String,
    },
    /// The caller is not authorized for this operation.
    Denied {
        /// Safe denial reason.
        reason: String,
    },
    /// The runtime failed to execute the operation.
    Failed {
        /// Safe diagnostic.
        message: String,
        /// Whether retrying may succeed.
        retryable: bool,
    },
    /// The operation was admitted but its outcome is unknown.
    OutcomeUnknown {
        /// Safe diagnostic.
        message: String,
    },
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ResultUnavailable { state } => {
                let label = match state {
                    RetainedResultState::Pending => "pending",
                    RetainedResultState::Expired => "expired",
                    RetainedResultState::Failed => "failed",
                    RetainedResultState::Cancelled => "cancelled",
                    RetainedResultState::Indeterminate => "indeterminate",
                    RetainedResultState::NotRetained => "not retained",
                };
                write!(formatter, "retained result unavailable: {label}")
            }
            Self::Unsupported => formatter.write_str("the runtime does not support this operation"),
            Self::InvalidIdentifier => formatter.write_str("the identifier is invalid"),
            Self::NotFound => formatter.write_str("the resource was not found"),
            Self::Conflict { reason } => write!(formatter, "the runtime is in conflict: {reason}"),
            Self::Denied { reason } => write!(formatter, "the operation was denied: {reason}"),
            Self::Failed { message, .. } => write!(formatter, "the runtime failed: {message}"),
            Self::OutcomeUnknown { message } => {
                write!(formatter, "the runtime outcome is unknown: {message}")
            }
        }
    }
}

impl std::error::Error for RuntimeError {}

impl RuntimeError {
    /// Returns whether the caller may retry the same operation.
    ///
    /// This is deliberately narrower than "something failed": an unknown
    /// outcome is *not* retryable, because repeating a call whose effects may
    /// already have happened can duplicate them. Use [`Self::recovery`] to see
    /// the distinct action instead.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Failed {
                retryable: true,
                ..
            }
        )
    }

    /// Returns the action a caller may safely take next.
    pub fn recovery(&self) -> Recovery {
        match self {
            Self::Failed {
                retryable: true, ..
            } => Recovery::Retry,
            Self::Failed {
                retryable: false, ..
            } => Recovery::DoNotRetry,
            Self::OutcomeUnknown { .. } => Recovery::Reconcile,
            Self::ResultUnavailable {
                state: RetainedResultState::Pending | RetainedResultState::Indeterminate,
            } => Recovery::Reconcile,
            Self::ResultUnavailable { .. } => Recovery::DoNotRetry,
            Self::Unsupported
            | Self::InvalidIdentifier
            | Self::NotFound
            | Self::Conflict { .. }
            | Self::Denied { .. } => Recovery::DoNotRetry,
        }
    }
}

/// What a caller may do after a runtime error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Recovery {
    /// The same call may be retried (transport or transient backend).
    Retry,
    /// The outcome is unknown: look it up before deciding anything.
    Reconcile,
    /// Retrying cannot help and the call must not be repeated.
    DoNotRetry,
}
