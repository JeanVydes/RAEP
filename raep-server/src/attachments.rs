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

    /// Marks the logical session closed: no new attachment is accepted and
    /// control is released.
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

    /// Returns whether the session is closed.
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

    /// Installs a binding only after its retention slot has been validated.
    /// An existing identity requires the exact current principal, mode and epoch.
    pub(crate) fn bind(
        &mut self,
        id: &AttachmentId,
        principal: Principal,
        access: AttachAccess,
        expected: Option<u64>,
        cursor: u64,
    ) -> Result<u64, AttachmentError> {
        let mode = access.mode();
        let takeover = match access {
            AttachAccess::Observe | AttachAccess::AcquireController => false,
            AttachAccess::ReplaceController { expected }
                if self.controller.as_ref() == Some(&expected) =>
            {
                true
            }
            AttachAccess::ReplaceController { .. } => {
                return Err(AttachmentError::StaleReservation)
            }
        };
        let current = self.generation_for(id, &principal, &mode);
        if current != expected || (current.is_none() && self.contains(id)) {
            return Err(AttachmentError::StaleReservation);
        }
        match mode {
            AttachMode::Observer if current.is_some() => {
                if self.closed || self.closing {
                    return Err(AttachmentError::SessionClosed);
                }
                let generation = self.next_generation()?;
                self.attachments
                    .get_mut(id)
                    .ok_or(AttachmentError::NotAttached)?
                    .generation = generation;
            }
            AttachMode::Observer => self.attach_observer(id.clone(), principal)?,
            AttachMode::Controller => {
                let mut reservation =
                    self.reserve_controller(id.clone(), principal, takeover || current.is_some())?;
                self.grant(&mut reservation)?;
            }
        }
        let binding = self
            .attachments
            .get_mut(id)
            .ok_or(AttachmentError::NotAttached)?;
        binding.emitted = cursor;
        Ok(binding.generation)
    }

    /// Records contiguous progress after a carrier emits a retained event.
    /// The transport cursor is not an acknowledgement or a retention policy.
    /// A delayed writer cannot report progress for a replacement attachment.
    pub(crate) fn record_emitted(
        &mut self,
        id: &AttachmentId,
        generation: u64,
        sequence: u64,
    ) -> Result<(), AttachmentError> {
        let binding = self
            .attachments
            .get_mut(id)
            .filter(|entry| entry.generation == generation)
            .ok_or(AttachmentError::StaleReservation)?;
        if binding.emitted.checked_add(1) != Some(sequence) {
            return Err(AttachmentError::InvalidSequence);
        }
        binding.emitted = sequence;
        Ok(())
    }

    pub(crate) fn emitted(
        &self,
        id: &AttachmentId,
        generation: u64,
    ) -> Result<u64, AttachmentError> {
        self.attachments
            .get(id)
            .filter(|binding| binding.generation == generation)
            .map(|binding| binding.emitted)
            .ok_or(AttachmentError::StaleReservation)
    }

    pub(crate) fn rewind(
        &mut self,
        id: &AttachmentId,
        generation: u64,
        cursor: u64,
    ) -> Result<(), AttachmentError> {
        let binding = self
            .attachments
            .get_mut(id)
            .filter(|binding| binding.generation == generation)
            .ok_or(AttachmentError::StaleReservation)?;
        if cursor > binding.emitted {
            return Err(AttachmentError::InvalidSequence);
        }
        binding.emitted = cursor;
        Ok(())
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

    /// Reserves control for a controller attachment.
    ///
    /// With no controller the reservation can be granted. With a live
    /// controller it succeeds only when `takeover` is requested, and the
    /// previous controller keeps control until [`AttachmentSet::grant`].
    ///
    /// # Errors
    ///
    /// Returns [`AttachmentError::ControllerHeld`] without takeover, or
    /// [`AttachmentError::TakeoverInProgress`] when another reservation is
    /// negotiating.
    pub fn reserve_controller(
        &mut self,
        id: AttachmentId,
        principal: Principal,
        takeover: bool,
    ) -> Result<Reservation, AttachmentError> {
        if self.closed || self.closing {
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
        if !self.attachments.contains_key(&id) && self.attachments.len() >= self.max_attachments {
            return Err(AttachmentError::LimitReached {
                max: self.max_attachments,
            });
        }
        let generation = self.next_generation()?;
        self.pending = Some(Pending {
            id: id.clone(),
            generation,
        });
        Ok(Reservation {
            attachment: Attachment {
                id,
                principal,
                mode: AttachMode::Controller,
                emitted: 0,
                generation,
            },
            generation,
            committed: false,
        })
    }

    /// Commits a reservation and returns the superseded controller.
    ///
    /// The superseded attachment is not left claiming controller mode: it is
    /// demoted to observer in the same transition. A reservation whose
    /// generation no longer matches the pending transition is stale and does
    /// nothing.
    ///
    /// # Errors
    ///
    /// Returns [`AttachmentError::StaleReservation`] when the reservation is
    /// stale, and [`AttachmentError::LimitReached`] or
    /// [`AttachmentError::SessionClosed`] when the transition cannot commit.
    pub fn grant(
        &mut self,
        reservation: &mut Reservation,
    ) -> Result<Option<AttachmentId>, AttachmentError> {
        if reservation.committed {
            return Err(AttachmentError::StaleReservation);
        }
        let pending = self
            .pending
            .as_ref()
            .ok_or(AttachmentError::StaleReservation)?;
        if pending.id != reservation.attachment.id || pending.generation != reservation.generation {
            return Err(AttachmentError::StaleReservation);
        }
        if self.closed || self.closing {
            return Err(AttachmentError::SessionClosed);
        }
        // Validate the replacement before mutating anything.
        let replacing = self.attachments.get(&reservation.attachment.id);
        if replacing.is_none() && self.attachments.len() >= self.max_attachments {
            return Err(AttachmentError::LimitReached {
                max: self.max_attachments,
            });
        }
        self.pending = None;
        self.attachments.insert(
            reservation.attachment.id.clone(),
            reservation.attachment.clone(),
        );
        let previous = self.controller.replace(reservation.attachment.id.clone());
        if let Some(previous_id) = &previous {
            if previous_id != &reservation.attachment.id {
                if let Some(attachment) = self.attachments.get_mut(previous_id) {
                    attachment.mode = AttachMode::Observer;
                }
            }
        }
        reservation.committed = true;
        Ok(previous)
    }

    /// Cancels a reservation, leaving control unchanged.
    ///
    /// A stale reservation cancels nothing.
    pub fn cancel(&mut self, reservation: Reservation) {
        if self.pending.as_ref().is_some_and(|pending| {
            pending.id == reservation.attachment.id && pending.generation == reservation.generation
        }) {
            self.pending = None;
        }
    }

    /// Removes one attachment.
    ///
    /// Removing the controller releases control; a pending reservation for it
    /// is dropped too.
    pub fn detach(&mut self, id: &AttachmentId) -> Option<Attachment> {
        if self.controller.as_ref() == Some(id) {
            self.controller = None;
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|pending| &pending.id == id)
        {
            self.pending = None;
        }
        self.attachments.remove(id)
    }

    /// Returns the attachment holding control for a principal, if any.
    ///
    /// A stateless carrier (an HTTP command) has no connection-scoped
    /// attachment of its own, so authority is resolved from the controller the
    /// principal actually holds on this session.
    pub fn controller_for(&self, principal: &Principal) -> Option<&AttachmentId> {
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

    /// Returns whether the attachment belongs to the principal and remains
    /// registered in this session.
    pub fn belongs_to(&self, id: &AttachmentId, principal: &Principal) -> bool {
        self.attachments
            .get(id)
            .is_some_and(|item| item.principal() == principal)
    }

    /// Resolves a binding only when its principal and mode still match.
    pub fn generation_for(
        &self,
        id: &AttachmentId,
        principal: &Principal,
        mode: &AttachMode,
    ) -> Option<u64> {
        self.attachments.get(id).and_then(|attachment| {
            (attachment.principal() == principal && attachment.mode == *mode)
                .then_some(attachment.generation)
        })
    }

    /// Resolves the authoritative mode only for the matching principal and
    /// attachment generation.
    pub fn mode_for_generation(
        &self,
        id: &AttachmentId,
        principal: &Principal,
        generation: u64,
    ) -> Option<AttachMode> {
        self.attachments.get(id).and_then(|attachment| {
            (attachment.principal() == principal && attachment.generation == generation)
                .then(|| attachment.mode())
        })
    }

    /// Removes an attachment only if the same authority generation is still
    /// installed. A stale connection cannot detach its replacement.
    pub fn detach_generation(&mut self, id: &AttachmentId, generation: u64) -> bool {
        if self
            .attachments
            .get(id)
            .is_some_and(|attachment| attachment.generation == generation)
        {
            self.detach(id);
            true
        } else {
            false
        }
    }

    /// Returns whether a takeover is negotiating.
    pub fn takeover_in_progress(&self) -> bool {
        self.pending.is_some()
    }
}

/// An in-progress controller change.
///
/// Dropping it without [`AttachmentSet::grant`] leaves the previous
/// controller in place and the pending transition blocked; callers should
/// [`AttachmentSet::cancel`] it on disconnect. A reservation is bound to one
/// authority transition by generation and can never grant a later one.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reservation {
    attachment: Attachment,
    generation: u64,
    committed: bool,
}

impl Reservation {
    /// Returns the attachment the reservation is for.
    pub fn attachment(&self) -> &Attachment {
        &self.attachment
    }

    /// Returns the authority transition this reservation belongs to.
    pub fn generation(&self) -> u64 {
        self.generation
    }
}
