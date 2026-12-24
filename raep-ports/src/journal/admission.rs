//! Durable operation admission classification.
use super::InteractionDenial;
use raep_types::{Domain, Response};

/// Durable operation admission classification.
#[derive(PartialEq)]
pub enum DurableAdmission<D: Domain> {
    /// Execution capacity was unavailable. No record was created or reclaimed.
    EffectLimit,
    /// The challenge is not eligible. No new reservation was made.
    InteractionDenied(InteractionDenial),
    /// No prior record exists and this call reserved execution.
    Fresh,
    /// Atomically reclaimed an exact indeterminate reservation under the fence.
    /// For a submission this permits only lookup of the original host receipt.
    Reclaimed,
    /// The exact operation is executing under another request.
    InFlight,
    /// A terminal outcome is available for replay.
    Replayed {
        /// Original operation outcome.
        outcome: Box<Response<D>>,
    },
    /// The operation may have taken effect and requires reconciliation.
    Indeterminate,
    /// An operation identity was reused with different semantics.
    Conflict,
}

impl<D: Domain> Clone for DurableAdmission<D> {
    fn clone(&self) -> Self {
        match self {
            Self::EffectLimit => Self::EffectLimit,
            Self::InteractionDenied(denial) => Self::InteractionDenied(*denial),
            Self::Fresh => Self::Fresh,
            Self::Reclaimed => Self::Reclaimed,
            Self::InFlight => Self::InFlight,
            Self::Replayed { outcome } => Self::Replayed {
                outcome: outcome.clone(),
            },
            Self::Indeterminate => Self::Indeterminate,
            Self::Conflict => Self::Conflict,
        }
    }
}

impl<D: Domain> std::fmt::Debug for DurableAdmission<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EffectLimit => formatter.write_str("DurableAdmission::EffectLimit"),
            Self::InteractionDenied(denial) => formatter
                .debug_tuple("DurableAdmission::InteractionDenied")
                .field(denial)
                .finish(),
            Self::Fresh => formatter.write_str("DurableAdmission::Fresh"),
            Self::Reclaimed => formatter.write_str("DurableAdmission::Reclaimed"),
            Self::InFlight => formatter.write_str("DurableAdmission::InFlight"),
            Self::Replayed { outcome } => formatter
                .debug_tuple("DurableAdmission::Replayed")
                .field(outcome)
                .finish(),
            Self::Indeterminate => formatter.write_str("DurableAdmission::Indeterminate"),
            Self::Conflict => formatter.write_str("DurableAdmission::Conflict"),
        }
    }
}
