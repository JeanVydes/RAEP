//! Cursor, confirmation and generation transitions for the bounded stream tracker.
use super::*;

impl<D: Domain> StreamTracker<D> {
    /// Confirms that the application has applied `sequence`.
    ///
    /// Only the next contiguous received sequence may be confirmed. Repeating
    /// an already confirmed value is idempotent. This cursor is the one safe
    /// to acknowledge to a server or include in a reconnect request.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConfirmationAhead`] for a sequence not received,
    /// [`ClientError::ConfirmationGap`] when an earlier delivery remains
    /// unconfirmed, or [`ClientError::NotPendingConfirmation`] for a sequence
    /// that was not offered to the application.
    pub fn confirm(&mut self, sequence: u64) -> Result<(), ClientError> {
        if sequence <= self.confirmed {
            return Ok(());
        }
        if sequence > self.received {
            return Err(ClientError::ConfirmationAhead {
                requested: sequence,
                received: self.received,
            });
        }
        let expected = self
            .confirmed
            .checked_add(1)
            .ok_or(ClientError::ConfirmationAhead {
                requested: sequence,
                received: self.received,
            })?;
        if sequence != expected {
            return Err(ClientError::ConfirmationGap {
                requested: sequence,
                expected,
            });
        }
        if self.pending.front().copied() != Some(sequence) {
            return Err(ClientError::NotPendingConfirmation);
        }
        self.pending.pop_front();
        self.confirmed = sequence;
        Ok(())
    }

    /// Returns the last contiguous sequence received from the carrier.
    pub fn received_cursor(&self) -> u64 {
        self.received
    }

    /// Last application-confirmed position for ACK and reconnect.
    pub fn cursor(&self) -> Option<StreamPosition> {
        Some(StreamPosition {
            stream: self.stream.clone()?,
            sequence: Sequence::new(self.confirmed)?,
        })
    }

    /// Returns the last application-confirmed sequence.
    pub fn confirmed_cursor(&self) -> u64 {
        self.confirmed
    }

    /// Returns the stream generation.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Starts a new stream generation after a server restart or replacement.
    ///
    /// Unconfirmed deliveries are discarded and the cursor returns to the
    /// application-confirmed sequence. The next frame must continue after it
    /// or the client detects a gap and reloads.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::GenerationExhausted`] when the counter overflows.
    pub fn replace_stream(&mut self) -> Result<(), ClientError> {
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or(ClientError::GenerationExhausted)?;
        self.seen.clear();
        self.order.clear();
        self.pending.clear();
        self.received = self.confirmed;
        Ok(())
    }

    /// Drops unconfirmed deliveries after an explicit replay discontinuity.
    /// The application-confirmed cursor remains authoritative.
    pub fn mark_discontinuity(&mut self) -> Result<(), ClientError> {
        self.replace_stream()
    }
    pub(crate) fn check_pending(&self, event: &Envelope<Event<D>>) -> Result<(), ClientError> {
        if self
            .seen
            .get(&event.header.metadata.position.sequence.get())
            != Some(event)
        {
            return Err(ClientError::NotPendingConfirmation);
        }
        Ok(())
    }
    pub(crate) fn bind(
        &mut self,
        binding: &raep_types::Attachment,
        after: Option<&StreamPosition>,
    ) -> Result<(), ClientError> {
        let sequence = after.map_or(0, |p| p.sequence.get());
        if after.is_some_and(|p| p.stream != binding.stream)
            || sequence > binding.high_water.map_or(0, Sequence::get)
        {
            return Err(ClientError::StreamReplaced);
        }
        self.replace_stream()?;
        self.session = Some(binding.session.clone());
        self.stream = Some(binding.stream.clone());
        self.confirmed = sequence;
        self.received = sequence;
        Ok(())
    }

    /// Rebuilds the client projection from an application-applied snapshot.
    /// The snapshot sequence becomes both the received and confirmed cursor.
    pub fn rebuild_at(&mut self, sequence: u64) -> Result<(), ClientError> {
        if sequence < self.confirmed {
            return Err(ClientError::CursorRegression {
                confirmed: self.confirmed,
                requested: sequence,
            });
        }
        self.replace_stream()?;
        self.received = sequence;
        self.confirmed = sequence;
        Ok(())
    }

    /// Returns how many received sequences await application confirmation.
    pub fn pending_confirmations(&self) -> usize {
        self.pending.len()
    }

    /// Returns how many sequences are remembered for deduplication.
    pub fn retained(&self) -> usize {
        self.seen.len()
    }
}
