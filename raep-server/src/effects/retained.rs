//! Map authorized result states to distinct protocol errors.
use super::EffectFailure;
use raep_ports::RetainedResultState;
use raep_types::StandardErrorCode as Code;

impl EffectFailure {
    pub(super) fn retained_state(state: RetainedResultState) -> Self {
        let (code, message) = match state {
            RetainedResultState::Pending => {
                return Self::Pending(super::protocol_error(
                    Code::InvalidPrecondition,
                    "retained result is pending",
                ));
            }
            RetainedResultState::Expired => (Code::ReplayUnavailable, "retained result expired"),
            RetainedResultState::Failed => (Code::BackendFailure, "retained operation failed"),
            RetainedResultState::Cancelled => (Code::Cancelled, "retained operation cancelled"),
            RetainedResultState::Indeterminate => return Self::unknown_effect(),
            RetainedResultState::NotRetained => (Code::Unsupported, "result was not retained"),
        };
        Self::rejected(code, message)
    }
}
