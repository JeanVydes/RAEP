//! Stable receipt namespace, independent of its bearer proof.
use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

/// A generation within an immutable slot of one volatile owner instance.
/// Possession of this public value confers no authority.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionLifetime {
    incarnation: [u8; 16],
    slot: u32,
    generation: NonZeroU64,
}

impl AdmissionLifetime {
    /// Names a namespace; does not verify its caller or original admission.
    pub const fn new(incarnation: [u8; 16], slot: u32, generation: NonZeroU64) -> Self {
        Self {
            incarnation,
            slot,
            generation,
        }
    }

    /// Descriptive index in the issuer's fixed roster, not an authorization.
    /// A host may locate its configured lane by this index; it must still compare
    /// the complete original lifetime and check current authority before use.
    pub const fn slot(self) -> u32 {
        self.slot
    }

    /// Monotonic generation within this instance and slot.
    pub const fn generation(self) -> NonZeroU64 {
        self.generation
    }
}
