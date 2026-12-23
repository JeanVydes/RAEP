#![warn(missing_docs)]

//! Request correlation.
//!
//! Every request the client sends has an envelope id; a server answer refers
//! to it in response metadata. Correlation is bounded: when every slot is occupied, a
//! new request is refused with [`ClientError::CorrelationFull`] instead of
//! silently forgetting an outstanding one. A caller that abandons a request
//! (cancellation, timeout, failed send) releases its slot with
//! [`crate::Client::forget`].

use crate::{ClientError, Unanswered};
use raep_types::*;
use std::collections::BTreeMap;

/// The outcome of matching one inbound frame.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Correlated {
    /// The frame answers a pending request.
    Answer {
        /// The request it answers.
        request: FrameId,
        /// The answer frame id.
        answer: FrameId,
    },
    /// The event is related to a pending request but does not finish it.
    ///
    /// For example, a lifecycle observation can refer to the submitted frame;
    /// the request remains pending until its correlated response arrives.
    RelatedEvent {
        /// The request this event relates to.
        request: FrameId,
        /// The related event frame id.
        event: FrameId,
    },
    /// The frame is an unsolicited event.
    Event,
    /// The frame answers an id the client never sent or already forgot.
    UnknownReference {
        /// The dangling reference.
        reference: FrameId,
    },
}

pub(crate) struct Requests<D: Domain> {
    pub pending: BTreeMap<FrameId, Unanswered<D>>,
    pub previous: Vec<Unanswered<D>>,
}

impl<D: Domain> Default for Requests<D> {
    fn default() -> Self {
        Self {
            pending: BTreeMap::new(),
            previous: Vec::new(),
        }
    }
}

impl<D: Domain> std::fmt::Debug for Requests<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Requests")
            .field("pending", &self.pending.len())
            .field("previous", &self.previous.len())
            .finish()
    }
}

impl<D: Domain> Requests<D> {
    pub fn check(
        &self,
        request: &Envelope<Request<D>>,
        capacity: usize,
        binding: Option<&Attachment>,
    ) -> Result<(), ClientError> {
        if self.pending.contains_key(&request.header.id) {
            return Err(ClientError::DuplicateRequest);
        }
        if self.pending.len() >= capacity {
            return Err(ClientError::CorrelationFull { capacity });
        }
        if matches!(request.message, Request::Attach(_))
            && (binding.is_some()
                || self
                    .pending
                    .values()
                    .any(|r| matches!(r.request(), Request::Attach(_))))
        {
            return Err(ClientError::Attachment);
        }
        if let Some(id) = request.message.attachment() {
            if binding.map(|a| &a.attachment) != Some(id) {
                return Err(ClientError::Attachment);
            }
        }
        Ok(())
    }
    pub fn related(&self, event: &Envelope<Event<D>>) -> Correlated {
        match &event.header.metadata.request {
            None => Correlated::Event,
            Some(id) if self.pending.contains_key(id) => Correlated::RelatedEvent {
                request: id.clone(),
                event: event.header.id.clone(),
            },
            Some(id) => Correlated::UnknownReference {
                reference: id.clone(),
            },
        }
    }
}

pub(crate) fn answers<D: Domain>(request: &Request<D>, response: &Response<D>) -> bool {
    match (request, response) {
        (_, Response::Rejected(_))
        | (Request::Discover(_), Response::Discovery(_))
        | (Request::Submit(_), Response::Accepted(_))
        | (Request::Invoke(_), Response::Invoked(_)) => true,
        (Request::Attach(r), Response::Attached(actual)) => {
            let target = match &r.target {
                SessionTarget::Existing(id) => *id == actual.session,
                SessionTarget::Create(_) | SessionTarget::ScopedCreate { .. } => true,
            };
            target && r.access.mode() == actual.mode
        }
        (Request::Detach(r), Response::Detached(id)) => r.attachment == *id,
        (Request::Close(_), Response::Closed(_)) => true,
        (Request::Resource(r), Response::Resource(item)) => item.resource == r.resource,
        (Request::Presentation(r), Response::Presentation(view)) => view.resource == r.resource,
        (Request::Cancel(r), Response::CancellationRequested(id)) => r.execution == *id,
        (Request::RespondInteraction(r), Response::InteractionReceived(id)) => r.interaction == *id,
        (Request::Steer(r), Response::Steered(result)) => {
            r.execution == result.execution && r.invocation == result.invocation
        }
        (Request::Transfer(_), Response::Transferred(_)) => true,
        (Request::StreamInput(r), Response::InputReceived(id)) => r.message == *id,
        _ => false,
    }
}
