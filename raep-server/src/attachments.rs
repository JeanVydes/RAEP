#![warn(missing_docs)]

//! Attachment authority for one session.
//!
//! The server owns connection attachment state; the runtime owns logical
//! session state. This module keeps the first half: who is attached, in which
//! mode, and who currently holds control. It is deliberately independent of
//! replay retention, request receipts and session ownership, which have their
//! own lifetimes.
//!
//! A controller change goes through a reservation: the previous controller
//! keeps its authority until the replacement is authorized and committed, and
//! a failed or cancelled reservation leaves the previous state coherent.
//! Every reservation belongs to one authority transition, identified by a
//! generation, so a stale reservation can never grant a newer one.

use raep_types::{AttachAccess, AttachMode, AttachmentId, Principal};
use std::collections::BTreeMap;
use std::fmt;

mod binding;
mod controller;
pub use controller::Reservation;

/// Attachment authority failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AttachmentError {
    /// An identifier was empty or too long.
    InvalidIdentifier,
    /// The session already has a controller and takeover was not requested.
    ControllerHeld {
        /// Attachment that holds control.
        holder: AttachmentId,
    },
    /// Another attachment is already negotiating control.
    TakeoverInProgress,
    /// The attachment does not exist.
    NotAttached,
    /// The attachment is not a controller.
    NotController,
    /// The per-session attachment bound was reached.
    LimitReached {
        /// Configured maximum.
        max: usize,
    },
    /// The session is closed and accepts no attachments.
    SessionClosed,
    /// The reservation was superseded by a newer authority transition.
    StaleReservation,
    /// Delivery did not advance contiguously or an ACK exceeds emitted progress.
    InvalidSequence,
    /// The attachment generation counter is exhausted.
    GenerationExhausted,
}

impl fmt::Display for AttachmentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidIdentifier => formatter.write_str("the identifier is invalid"),
            Self::ControllerHeld { holder } => {
                write!(formatter, "controller is held by {holder}")
            }
            Self::TakeoverInProgress => formatter.write_str("a takeover is already in progress"),
            Self::NotAttached => formatter.write_str("the attachment does not exist"),
            Self::NotController => formatter.write_str("the attachment is not a controller"),
            Self::LimitReached { max } => write!(formatter, "at most {max} attachments"),
            Self::SessionClosed => formatter.write_str("the session is closed"),
            Self::StaleReservation => formatter.write_str("the reservation is stale"),
            Self::InvalidSequence => {
                formatter.write_str("the position is outside the emitted stream")
            }
            Self::GenerationExhausted => {
                formatter.write_str("the attachment generation is exhausted")
            }
        }
    }
}

impl std::error::Error for AttachmentError {}

/// One live attachment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Attachment {
    id: AttachmentId,
    principal: Principal,
    mode: AttachMode,
    generation: u64,
    emitted: u64,
}

impl Attachment {
    /// Returns the attachment identity.
    pub fn id(&self) -> &AttachmentId {
        &self.id
    }

    /// Returns the authenticated principal.
    pub fn principal(&self) -> &Principal {
        &self.principal
    }

    /// Returns the attachment mode.
    pub fn mode(&self) -> AttachMode {
        self.mode.clone()
    }

    /// Returns the authority generation assigned when this attachment opened.
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

/// The attachment state of one session.
///
/// It is a single-resource object on purpose: callers lock one session's
/// attachments, never a global dispatcher.
#[derive(Clone, Debug)]
pub struct AttachmentSet {
    max_attachments: usize,
    closed: bool,
    closing: bool,
    attachments: BTreeMap<AttachmentId, Attachment>,
    controller: Option<AttachmentId>,
    pending: Option<Pending>,
    generation: u64,
}

#[derive(Clone, Debug)]
struct Pending {
    id: AttachmentId,
    generation: u64,
}

impl AttachmentSet {
    /// Creates an empty set with a positive attachment bound.
    pub fn new(max_attachments: usize) -> Self {
        Self {
            max_attachments: max_attachments.max(1),
            closed: false,
            closing: false,
            attachments: BTreeMap::new(),
            controller: None,
            pending: None,
            generation: 0,
        }
    }

    /// Forbids new bindings and effects. Existing identities are retained for
    /// already-authorized delivery and receipt lookup, not new dispatch.
    pub fn close(&mut self) {
        self.closed = true;
        self.closing = false;
        self.pending = None;
    }

    /// Reserves the terminal close transition while the host runtime closes
    /// its session. New attachments and mutations are rejected meanwhile.
    pub fn begin_close(&mut self) -> bool {
        if self.closed || self.closing {
            return false;
        }
        self.closing = true;
        true
    }

    /// Reopens the protocol session after the host definitely rejected close.
    pub fn cancel_close(&mut self) {
        if !self.closed {
            self.closing = false;
        }
    }

    /// Checks whether a new host effect may be reserved under the session
    /// ordering permit. An existing binding alone cannot authorize effects
    /// during close, even if the caller retains its controller generation.
    pub fn accepts_effects(&self) -> bool {
        !self.is_closed()
    }

    /// Returns whether the session is closing or closed.
    pub fn is_closed(&self) -> bool {
        self.closed || self.closing
    }

    /// Returns the current controller.
    pub fn controller(&self) -> Option<&Attachment> {
        self.controller
            .as_ref()
            .and_then(|id| self.attachments.get(id))
    }

    /// Returns every attachment, observers included.
    pub fn attachments(&self) -> impl Iterator<Item = &Attachment> {
        self.attachments.values()
    }

    /// Returns whether an attachment identity is currently registered.
    pub fn contains(&self, id: &AttachmentId) -> bool {
        self.attachments.contains_key(id)
    }

    /// Returns the number of attachments.
    pub fn len(&self) -> usize {
        self.attachments.len()
    }

    /// Returns whether nothing is attached.
    pub fn is_empty(&self) -> bool {
        self.attachments.is_empty()
    }

    /// Attaches an observer immediately.
    ///
    /// # Errors
    ///
    /// Returns a bound or closure error, or a duplicate attachment.
    pub fn attach_observer(
        &mut self,
        id: AttachmentId,
        principal: Principal,
    ) -> Result<(), AttachmentError> {
        let generation = self.next_generation()?;
        self.open(Attachment {
            id,
            principal,
            mode: AttachMode::Observer,
            emitted: 0,
            generation,
        })
    }

    fn open(&mut self, attachment: Attachment) -> Result<(), AttachmentError> {
        if self.closed || self.closing {
            return Err(AttachmentError::SessionClosed);
        }
        if self.attachments.contains_key(&attachment.id) {
            return Err(AttachmentError::NotAttached);
        }
        if self.attachments.len() >= self.max_attachments {
            return Err(AttachmentError::LimitReached {
                max: self.max_attachments,
            });
        }
        self.attachments.insert(attachment.id.clone(), attachment);
        Ok(())
    }

    fn next_generation(&mut self) -> Result<u64, AttachmentError> {
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or(AttachmentError::GenerationExhausted)?;
        Ok(self.generation)
    }
}
