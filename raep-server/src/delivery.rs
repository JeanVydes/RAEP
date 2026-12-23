//! A single sequencing owner per stream. A candidate has no authority until
//! durable commit succeeds. Replay, live delivery and ACK all use that stream.
use crate::{
    attachments::{AttachmentError, AttachmentSet},
    config::ServerConfig,
};
use raep_core::{DeliveryError, ReplayWindow};
use raep_types::{
    AttachAccess, AttachmentId, Domain, Envelope, ErrorCode, Event, EventPosition, FrameId,
    Principal, ProtocolError, ReplayGap, Sequence, SessionId, StandardErrorCode as Code, StreamId,
    StreamPosition,
};
mod publication;

struct Retained<D: Domain> {
    event: Envelope<Event<D>>,
    bytes: usize,
}

/// Session-owned retention and publication. Access under the session's
/// ordered publication permit, including durable append before publish.
pub struct SessionDelivery<D: Domain> {
    session: SessionId,
    stream: StreamId,
    replay: ReplayWindow<Retained<D>>,
    max_bytes: usize,
    frame_bytes: usize,
}

fn failure(code: Code, message: &str) -> ProtocolError {
    ProtocolError::new(ErrorCode::Standard(code), message)
}
fn authority(error: AttachmentError) -> ProtocolError {
    match error {
        AttachmentError::LimitReached { .. } | AttachmentError::GenerationExhausted => {
            failure(Code::ResourceExhausted, "attachment capacity exhausted")
        }
        AttachmentError::ControllerHeld { .. } | AttachmentError::TakeoverInProgress => {
            failure(Code::Conflict, "controller unavailable")
        }
        AttachmentError::InvalidSequence | AttachmentError::SessionClosed => {
            failure(Code::InvalidPrecondition, "invalid stream state")
        }
        AttachmentError::NotController
        | AttachmentError::NotAttached
        | AttachmentError::StaleReservation
        | AttachmentError::InvalidIdentifier => {
            failure(Code::Forbidden, "attachment authority changed")
        }
    }
}

impl<D: Domain> SessionDelivery<D> {
    /// Creates a fresh stream or starts restoring a fenced durable snapshot.
    pub fn new(
        session: SessionId,
        stream: StreamId,
        config: &ServerConfig,
        high_water: u64,
    ) -> Result<Self, DeliveryError> {
        let limits = &config.replay;
        let max_bytes = limits.bytes.get();
        let frame_bytes = usize::try_from(config.connection.frame_bytes.get())
            .map_err(|_| DeliveryError::InvalidLimit)?
            .min(max_bytes);
        let replay = ReplayWindow::resume_at_with_consumer_limit(
            limits.events.get(),
            limits.consumers.get(),
            high_water,
        )?
        .with_retention_bytes(max_bytes, |item: &Retained<D>| item.bytes)?;
        Ok(Self {
            session,
            stream,
            replay,
            frame_bytes,
            max_bytes,
        })
    }
    /// Session protected by the storage fence.
    pub fn session(&self) -> &SessionId {
        &self.session
    }
    /// Stable identity, preserved across restarts.
    pub fn stream(&self) -> &StreamId {
        &self.stream
    }
    /// Last committed sequence, or zero at origin.
    pub fn high_water(&self) -> u64 {
        self.replay.high_water()
    }
    /// Earliest recoverable position. No implicit substitution of a later cursor.
    pub fn oldest_retained(&self) -> Option<u64> {
        self.replay.first_sequence()
    }
    fn checked_position(&self, position: &StreamPosition) -> Result<u64, ProtocolError> {
        if position.stream != self.stream {
            return Err(failure(
                Code::InvalidPrecondition,
                "position belongs to another stream",
            ));
        }
        Ok(position.sequence.get())
    }
    fn after(&self, after: Option<&StreamPosition>) -> Result<u64, ProtocolError> {
        let cursor = after
            .map(|p| self.checked_position(p))
            .transpose()?
            .unwrap_or(0);
        self.replay
            .validate_cursor(cursor)
            .map_err(|error| self.delivery_error(error))?;
        Ok(cursor)
    }
    fn delivery_error(&self, error: DeliveryError) -> ProtocolError {
        match error {
            DeliveryError::ReplayTruncated { .. } => ProtocolError::replay_unavailable(
                "retained stream has a gap",
                ReplayGap {
                    stream: self.stream.clone(),
                    earliest: self.oldest_retained().and_then(Sequence::new),
                    high_water: Sequence::new(self.high_water()),
                },
            ),
            DeliveryError::CursorInFuture { .. } => {
                failure(Code::InvalidPrecondition, "cursor is ahead of stream")
            }
            DeliveryError::FrameLimit { .. }
            | DeliveryError::ItemTooLarge { .. }
            | DeliveryError::ConsumerLimit { .. }
            | DeliveryError::SequenceExhausted
            | DeliveryError::GenerationExhausted
            | DeliveryError::AdmissionSaturated { .. } => {
                failure(Code::ResourceExhausted, "delivery bound exceeded")
            }
            DeliveryError::WrongStream
            | DeliveryError::IncompleteRecovery
            | DeliveryError::NonContiguous { .. }
            | DeliveryError::NonMonotonic { .. }
            | DeliveryError::InvalidCapacity
            | DeliveryError::InvalidLimit => {
                failure(Code::InvalidPrecondition, "stream not available")
            }
        }
    }
    /// Atomically replaces consumer cursor and authority. The controller CAS
    /// and prior transport epoch are checked separately, under one session lock.
    pub fn bind(
        &mut self,
        bindings: &mut AttachmentSet,
        id: AttachmentId,
        principal: Principal,
        access: AttachAccess,
        expected_generation: Option<u64>,
        after: Option<&StreamPosition>,
    ) -> Result<u64, ProtocolError> {
        let cursor = self.after(after)?;
        let install = self
            .replay
            .prepare_consumer_at(id.as_str(), cursor)
            .map_err(|_| failure(Code::ResourceExhausted, "consumer capacity exhausted"))?;
        let generation = bindings
            .bind(&id, principal, access, expected_generation, cursor)
            .map_err(authority)?;
        install();
        Ok(generation)
    }
    /// Reads a bounded batch. Reading or queueing it advances neither ACK nor emission.
    pub fn events(
        &self,
        bindings: &AttachmentSet,
        id: &AttachmentId,
        generation: u64,
        max_items: usize,
    ) -> Result<Vec<Envelope<Event<D>>>, ProtocolError> {
        let seen = bindings.emitted(id, generation).map_err(authority)?;
        let batch = self
            .replay
            .replay_batch_after(seen, max_items, self.max_bytes, |entry| entry.bytes)
            .map_err(|error| self.delivery_error(error))?;
        Ok(batch
            .into_items()
            .into_iter()
            .map(|(_, record)| record.event)
            .collect())
    }
    /// Only the successful carrier writer advances this epoch's emitted ceiling.
    pub fn record_emitted(
        &self,
        bindings: &mut AttachmentSet,
        id: &AttachmentId,
        generation: u64,
        position: &StreamPosition,
    ) -> Result<(), ProtocolError> {
        let sequence = self.checked_position(position)?;
        if sequence > self.high_water() {
            return Err(failure(Code::InvalidPrecondition, "unknown event"));
        }
        bindings
            .record_emitted(id, generation, sequence)
            .map_err(authority)
    }
    /// ACK confirms client processing up to an emitted position, not effects.
    pub fn acknowledge(
        &mut self,
        bindings: &AttachmentSet,
        id: &AttachmentId,
        generation: u64,
        position: &StreamPosition,
    ) -> Result<(), ProtocolError> {
        let emitted = bindings.emitted(id, generation).map_err(authority)?;
        let sequence = self.checked_position(position)?;
        if sequence > emitted {
            return Err(failure(
                Code::InvalidPrecondition,
                "event has not been emitted",
            ));
        }
        self.replay
            .acknowledge(id.as_str(), sequence)
            .map_err(|error| self.delivery_error(error))
    }
    /// Requests redelivery without advancing an acknowledgement or skipping events.
    pub fn replay(
        &self,
        bindings: &mut AttachmentSet,
        id: &AttachmentId,
        generation: u64,
        after: Option<&StreamPosition>,
    ) -> Result<(), ProtocolError> {
        bindings.emitted(id, generation).map_err(authority)?;
        let cursor = self.after(after)?;
        bindings.rewind(id, generation, cursor).map_err(authority)
    }
    /// Unregister only after detaching the matching generation.
    pub fn unregister_consumer(&mut self, id: &AttachmentId) {
        self.replay.unregister_consumer(id.as_str());
    }
}

impl<D: Domain> Clone for Retained<D> {
    fn clone(&self) -> Self {
        Self {
            event: self.event.clone(),
            bytes: self.bytes,
        }
    }
}
