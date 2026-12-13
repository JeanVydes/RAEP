//! Transport epochs, emitted progress and authority lookups.
use super::*;
impl AttachmentSet {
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
    /// This lookup does not authorize a request. Even over HTTP, dispatch
    /// checks the connection's binding, attachment generation and current
    /// mode rather than granting control by principal alone.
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
}
