#![warn(missing_docs)]

use std::error::Error;
use std::fmt;

/// Returned when a sequence allocator has no value left to allocate.
///
/// The sequence space is `u64`. Exhaustion is reachable after a durable
/// high-water mark of [`u64::MAX`]; it is reported instead of wrapping or
/// saturating, because a repeated sequence would break replay and delivery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SequenceExhausted;

impl fmt::Display for SequenceExhausted {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the sequence space is exhausted")
    }
}

impl Error for SequenceExhausted {}

/// Allocates strictly increasing, contiguous sequence numbers for one stream.
///
/// The allocator starts after a durable high-water mark, so a restarted
/// process continues the stream instead of reissuing values:
///
/// ```
/// use raep_core::Sequencer;
///
/// let mut sequencer = Sequencer::from_high_water(41);
/// assert_eq!(sequencer.allocate(), Ok(42));
/// assert_eq!(sequencer.allocate(), Ok(43));
/// ```
///
/// Allocation is fallible: at [`u64::MAX`] the next call returns
/// [`SequenceExhausted`] and the allocator stays exhausted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Sequencer {
    next: Option<u64>,
}

impl Default for Sequencer {
    fn default() -> Self {
        Self::from_high_water(0)
    }
}

impl Sequencer {
    /// Resumes allocation after the last durable sequence.
    ///
    /// A high-water mark of `u64::MAX` produces an exhausted allocator.
    pub fn from_high_water(high_water: u64) -> Self {
        Self {
            next: high_water.checked_add(1),
        }
    }

    /// Returns the next sequence and advances the allocator.
    ///
    /// # Errors
    ///
    /// Returns [`SequenceExhausted`] when no value remains.
    pub fn allocate(&mut self) -> Result<u64, SequenceExhausted> {
        let current = self.next.ok_or(SequenceExhausted)?;
        self.next = current.checked_add(1);
        Ok(current)
    }

    /// Returns the next sequence without advancing the allocator.
    pub fn peek(&self) -> Option<u64> {
        self.next
    }

    /// Returns whether the sequence space is exhausted.
    pub fn is_exhausted(&self) -> bool {
        self.next.is_none()
    }
}
