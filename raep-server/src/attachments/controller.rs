//! Two-phase controller handoff. No rights change until grant.
use super::*;
impl AttachmentSet {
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
