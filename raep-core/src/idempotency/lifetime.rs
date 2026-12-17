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

    /// Monotonic generation within this instance and slot.
    pub const fn generation(self) -> NonZeroU64 {
        self.generation
    }
}
