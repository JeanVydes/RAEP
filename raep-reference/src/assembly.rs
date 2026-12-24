//! Bounded output assembly for one ordered, authorized reference-domain stream.
use crate::{
    Content, ContentPart, Event, Frame, Message, MessageEvent, MessageId, Observed, ReferenceDomain,
};
use raep_client::{Delivery, Processed};
use raep_types::{ExecutionId, Sequence, SessionId, StreamId};
use std::{collections::BTreeMap, io, num::NonZeroUsize};

/// A failed update never advances the message projection. Do not confirm it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AssemblyError {
    /// The event belongs to another session or stream.
    #[error("wrong message stream")]
    Stream,
    /// A missing position must be recovered before applying further output.
    #[error("message projection needs contiguous replay or rebuild")]
    Gap,
    /// An opening, update or close contradicts the current lifecycle.
    #[error("message not open, already opened, empty or bound to another execution")]
    Lifecycle,
    /// A complete part must use the next contiguous index.
    #[error("invalid part index")]
    Index,
    /// A delta can only append to an existing text part at its exact byte length.
    #[error("invalid text delta target or byte offset")]
    Delta,
    /// The byte, part or live identity limit would be exceeded.
    #[error("message assembly capacity exhausted")]
    Capacity,
}

/// A consumer-owned projection, separate from delivery and ACK state.
/// Feed every processed frame in order, including non-message observations.
/// Apply the returned value before confirming the frame. Keep this projection
/// across a reconnect at the same applied position, never across a change of
/// principal or stream. For a gap, recover the missing suffix or drop it and
/// start again at a trusted boundary without incomplete messages.
pub struct MessageAssembler {
    session: SessionId,
    stream: StreamId,
    applied: u64,
    limit: NonZeroUsize,
    remaining: usize,
    messages: BTreeMap<MessageId, Output>,
}

struct Output {
    execution: ExecutionId,
    // A closed identity stays reserved until execution settlement.
    parts: Option<Vec<ContentPart>>,
    charged: usize,
}

impl MessageAssembler {
    /// Start at origin or the last applied sequence of this attachment's stream.
    /// Never use its high-water mark as proof of application. Bound all retained
    /// identities (open and closed until settlement) and the total buffered bytes
    /// of JSON-encoded complete parts plus raw UTF-8 delta text.
    pub fn new(
        attachment: &raep_types::Attachment,
        after: Option<Sequence>,
        identities: NonZeroUsize,
        bytes: NonZeroUsize,
    ) -> Self {
        Self {
            session: attachment.session.clone(),
            stream: attachment.stream.clone(),
            applied: after.map_or(0, |s| s.get()),
            limit: identities,
            remaining: bytes.get(),
            messages: BTreeMap::new(),
        }
    }

    /// Remaining byte budget for buffered parts and delta text.
    pub fn remaining_bytes(&self) -> usize {
        self.remaining
    }

    /// Only a valid close produces a complete typed message. Execution settlement
    /// discards any unfinished output without fabricating a message. The client
    /// tracker, not this projection, determines which deliveries are duplicates.
    ///
    /// # Errors
    /// Rejects discontinuity, identity mismatch, invalid updates and overflows.
    pub fn apply(
        &mut self,
        processed: &Processed<ReferenceDomain>,
    ) -> Result<Option<Observed<Message>>, AssemblyError> {
        if matches!(
            processed.delivery,
            Delivery::Gap { .. } | Delivery::ReplayExpired { .. } | Delivery::Interrupted
        ) {
            return Err(AssemblyError::Gap);
        }
        let Frame::Event(event) = &processed.frame else {
            return Ok(None);
        };
        let metadata = &event.header.metadata;
        if metadata.session != self.session || metadata.position.stream != self.stream {
            return Err(AssemblyError::Stream);
        }
        let Delivery::Deliver { sequence } = processed.delivery else {
            return Ok(None);
        };
        if metadata.position.sequence.get() != sequence
            || self.applied.checked_add(1) != Some(sequence)
        {
            return Err(AssemblyError::Gap);
        }
        let result = match &event.message {
            Event::Message(observed) => self.update(observed)?,
            Event::Execution(phase) if phase.observation.is_terminal() => {
                self.messages.retain(|_, output| {
                    if output.execution != phase.execution_id {
                        return true;
                    }
                    self.remaining = self.remaining.saturating_add(output.charged);
                    false
                });
                None
            }
            _ => None,
        };
        self.applied = sequence;
        Ok(result)
    }

    fn update(
        &mut self,
        observed: &Observed<MessageEvent>,
    ) -> Result<Option<Observed<Message>>, AssemblyError> {
        let id = match &observed.value {
            MessageEvent::Opened(id) => {
                if self.messages.contains_key(id) {
                    return Err(AssemblyError::Lifecycle);
                }
                if self.messages.len() >= self.limit.get() {
                    return Err(AssemblyError::Capacity);
                }
                self.messages.insert(
                    id.clone(),
                    Output {
                        execution: observed.execution.clone(),
                        parts: Some(Vec::new()),
                        charged: 0,
                    },
                );
                return Ok(None);
            }
            MessageEvent::PartAdded(part) => &part.message,
            MessageEvent::PartDelta(delta) => &delta.message,
            MessageEvent::Closed(id) => id,
        };
        let output = self
            .messages
            .get_mut(id)
            .filter(|output| output.execution == observed.execution)
            .ok_or(AssemblyError::Lifecycle)?;
        let parts = output.parts.as_mut().ok_or(AssemblyError::Lifecycle)?;
        let charge = match &observed.value {
            MessageEvent::PartAdded(part) => {
                if usize::try_from(part.index).ok() != Some(parts.len()) {
                    return Err(AssemblyError::Index);
                }
                if parts.len() >= Content::MAX_LEN {
                    return Err(AssemblyError::Capacity);
                }
                let mut counter = Budget(self.remaining);
                serde_json::to_writer(&mut counter, &part.part)
                    .map_err(|_| AssemblyError::Capacity)?;
                let charge = self
                    .remaining
                    .checked_sub(counter.0)
                    .ok_or(AssemblyError::Capacity)?;
                parts.push(part.part.clone());
                charge
            }
            MessageEvent::PartDelta(delta) => {
                let index = usize::try_from(delta.index).map_err(|_| AssemblyError::Index)?;
                let Some(ContentPart::Text(text)) = parts.get_mut(index) else {
                    return Err(AssemblyError::Delta);
                };
                if usize::try_from(delta.offset).ok() != Some(text.len()) {
                    return Err(AssemblyError::Delta);
                }
                if delta.text.len() > self.remaining {
                    return Err(AssemblyError::Capacity);
                }
                text.push_str(&delta.text);
                delta.text.len()
            }
            MessageEvent::Closed(_) => {
                if parts.is_empty() {
                    return Err(AssemblyError::Lifecycle);
                }
                let content =
                    Content::new(std::mem::take(parts)).map_err(|_| AssemblyError::Lifecycle)?;
                output.parts = None;
                self.remaining = self
                    .remaining
                    .saturating_add(std::mem::take(&mut output.charged));
                return Ok(Some(Observed {
                    execution: observed.execution.clone(),
                    value: Message {
                        id: id.clone(),
                        content,
                    },
                }));
            }
            MessageEvent::Opened(_) => return Err(AssemblyError::Lifecycle),
        };
        // The budget was checked before mutating any part.
        output.charged = output.charged.saturating_add(charge);
        self.remaining = self.remaining.saturating_sub(charge);
        Ok(None)
    }
}

// Count the serialized cost of structured/extension parts without allocating
// a second copy of a potentially large JSON document.
struct Budget(usize);
impl io::Write for Budget {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(bytes.len())
            .ok_or(io::ErrorKind::WriteZero)?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
