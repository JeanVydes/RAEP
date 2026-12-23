//! Pre-commit size checks, publication and restore share one sequence owner.
use super::*;
impl<D: Domain> SessionDelivery<D> {
    /// Prepares a candidate without advancing any counter. A failed append
    /// cannot burn a number or leave a hole. Ambiguous writes require recovery.
    pub fn prepare(
        &self,
        event: Event<D>,
        request: Option<FrameId>,
        timestamp: i64,
    ) -> Result<Envelope<Event<D>>, DeliveryError> {
        let sequence = self
            .high_water()
            .checked_add(1)
            .and_then(Sequence::new)
            .ok_or(DeliveryError::SequenceExhausted)?;
        let position = StreamPosition {
            stream: self.stream.clone(),
            sequence,
        };
        let metadata = EventPosition {
            session: self.session.clone(),
            position,
            request,
        };
        let envelope = Envelope::new(FrameId::generate(), timestamp, metadata, event);
        self.check_size(&envelope)?;
        Ok(envelope)
    }
    fn check_size(&self, event: &Envelope<Event<D>>) -> Result<usize, DeliveryError> {
        crate::encoded_size(event, self.frame_bytes).ok_or(DeliveryError::FrameLimit {
            sequence: event.header.metadata.position.sequence.get(),
            limit: self.frame_bytes,
        })
    }
    fn retained(&self, event: Envelope<Event<D>>) -> Result<(u64, Retained<D>), DeliveryError> {
        let meta = &event.header.metadata;
        if meta.session != self.session || meta.position.stream != self.stream {
            return Err(DeliveryError::WrongStream);
        }
        let bytes = self.check_size(&event)?;
        Ok((meta.position.sequence.get(), Retained { bytes, event }))
    }
    /// Publishes the already committed next event.
    pub fn publish(&mut self, event: Envelope<Event<D>>) -> Result<(), DeliveryError> {
        let (sequence, item) = self.retained(event)?;
        self.replay.append(sequence, item)
    }
    /// Restores one item of a contiguous durable suffix without resequencing it.
    pub fn restore(&mut self, event: Envelope<Event<D>>) -> Result<(), DeliveryError> {
        let (sequence, item) = self.retained(event)?;
        self.replay.restore(sequence, item)
    }
    /// Reject a partial snapshot before exposing any restored events.
    pub fn finish_restore(&self) -> Result<(), DeliveryError> {
        if self
            .replay
            .last_sequence()
            .is_some_and(|last| last != self.high_water())
        {
            return Err(DeliveryError::IncompleteRecovery);
        }
        Ok(())
    }
}
