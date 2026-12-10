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

use raep_types::AttachMode;
use std::collections::BTreeMap;
use std::fmt;

/// Identity of one client attachment, distinct from the connection and the
/// session it targets.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct AttachmentId(String);

impl AttachmentId {
    /// Creates a bounded attachment identifier.
    ///
    /// # Errors
    ///
    /// Returns [`AttachmentError::InvalidIdentifier`] when empty or longer
    /// than 128 characters.
    pub fn new(value: impl Into<String>) -> Result<Self, AttachmentError> {
        let value = value.into();
        if value.is_empty() || value.chars().count() > 128 {
            return Err(AttachmentError::InvalidIdentifier);
        }
        Ok(Self(value))
    }

    /// Returns the identifier text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AttachmentId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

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
        }
    }
}

impl std::error::Error for AttachmentError {}

/// One live attachment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Attachment {
    id: AttachmentId,
    principal: String,
    mode: AttachMode,
}

impl Attachment {
    /// Returns the attachment identity.
    pub fn id(&self) -> &AttachmentId {
        &self.id
    }

    /// Returns the authenticated principal.
    pub fn principal(&self) -> &str {
        &self.principal
    }

    /// Returns the attachment mode.
    pub fn mode(&self) -> AttachMode {
        self.mode.clone()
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
    attachments: BTreeMap<AttachmentId, Attachment>,
    controller: Option<AttachmentId>,
    pending: Option<AttachmentId>,
}

impl AttachmentSet {
    /// Creates an empty set with a positive attachment bound.
    pub fn new(max_attachments: usize) -> Self {
        Self {
            max_attachments: max_attachments.max(1),
            closed: false,
            attachments: BTreeMap::new(),
            controller: None,
            pending: None,
        }
    }

    /// Marks the logical session closed; no new attachment is accepted.
    pub fn close(&mut self) {
        self.closed = true;
        self.pending = None;
    }

    /// Returns whether the session is closed.
    pub fn is_closed(&self) -> bool {
        self.closed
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
        principal: impl Into<String>,
    ) -> Result<(), AttachmentError> {
        self.open(Attachment {
            id,
            principal: principal.into(),
            mode: AttachMode::Observer,
        })
    }

    fn open(&mut self, attachment: Attachment) -> Result<(), AttachmentError> {
        if self.closed {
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

    /// Reserves control for a controller attachment.
    ///
    /// With no controller the reservation commits immediately. With a live
    /// controller it succeeds only when `takeover` is requested, and the
    /// previous controller keeps control until [`Reservation::grant`].
    ///
    /// # Errors
    ///
    /// Returns [`AttachmentError::ControllerHeld`] without takeover, or
    /// [`AttachmentError::TakeoverInProgress`] when another reservation is
    /// negotiating.
    pub fn reserve_controller(
        &mut self,
        id: AttachmentId,
        principal: impl Into<String>,
        takeover: bool,
    ) -> Result<Reservation, AttachmentError> {
        if self.closed {
            return Err(AttachmentError::SessionClosed);
        }
        if self.pending.is_some() {
            return Err(AttachmentError::TakeoverInProgress);
        }
        if let Some(holder) = &self.controller {
            if !takeover {
                return Err(AttachmentError::ControllerHeld {
                    holder: holder.clone(),
                });
            }
        }
        self.pending = Some(id.clone());
        Ok(Reservation {
            attachment: Attachment {
                id,
                principal: principal.into(),
                mode: AttachMode::Controller,
            },
            committed: false,
        })
    }

    /// Commits a reservation and returns the superseded controller.
    ///
    /// # Errors
    ///
    /// Returns [`AttachmentError::NotAttached`] when the reservation is stale.
    pub fn grant(
        &mut self,
        reservation: &mut Reservation,
    ) -> Result<Option<AttachmentId>, AttachmentError> {
        if reservation.committed || self.pending.as_ref() != Some(&reservation.attachment.id) {
            return Err(AttachmentError::NotAttached);
        }
        if self.closed {
            return Err(AttachmentError::SessionClosed);
        }
        self.pending = None;
        self.open(reservation.attachment.clone())?;
        let previous = self.controller.replace(reservation.attachment.id.clone());
        reservation.committed = true;
        Ok(previous)
    }

    /// Cancels a reservation, leaving control unchanged.
    pub fn cancel(&mut self, reservation: Reservation) {
        if self.pending.as_ref() == Some(&reservation.attachment.id) {
            self.pending = None;
        }
    }

    /// Removes one attachment.
    ///
    /// Removing the controller releases control.
    pub fn detach(&mut self, id: &AttachmentId) -> Option<Attachment> {
        if self.controller.as_ref() == Some(id) {
            self.controller = None;
        }
        if self.pending.as_ref() == Some(id) {
            self.pending = None;
        }
        self.attachments.remove(id)
    }

    /// Returns the attachment holding control for a principal, if any.
    ///
    /// A stateless carrier (an HTTP command) has no connection-scoped
    /// attachment of its own, so authority is resolved from the controller the
    /// principal actually holds on this session.
    pub fn controller_for(&self, principal: &str) -> Option<&AttachmentId> {
        self.controller.as_ref().filter(|id| {
            self.attachments
                .get(*id)
                .is_some_and(|attachment| attachment.principal() == principal)
        })
    }

    /// Returns whether the attachment holds control right now.
    pub fn holds_control(&self, id: &AttachmentId) -> bool {
        self.controller.as_ref() == Some(id)
    }
}

/// An in-progress controller change.
///
/// Dropping it without [`AttachmentSet::grant`] leaves the previous
/// controller in place.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reservation {
    attachment: Attachment,
    committed: bool,
}

impl Reservation {
    /// Returns the attachment the reservation is for.
    pub fn attachment(&self) -> &Attachment {
        &self.attachment
    }
}
