//! Revalidate the original response binding, without extending its lifetime.
use super::AdmittedOperation;
use crate::{connection::ConnectionContext, control::wall_millis, dispatch::RequestClock};
use raep_ports::ControllerLease;
use raep_types::{AttachMode, AttachmentId};
use std::sync::Arc;

impl AdmittedOperation {
    pub(crate) fn controller(
        &self,
        connection: ConnectionContext,
        attachment: AttachmentId,
        generation: u64,
        clock: RequestClock,
    ) -> ControllerLease {
        // Reload can reset the attachment generation counter. Capture the
        // admission epoch, never the epoch at callback or effect time.
        let epoch = self.epoch;
        let weak = Arc::downgrade(&self.session);
        ControllerLease::new(self.session.id().clone(), attachment, move |id| {
            let Some(session) = weak.upgrade() else {
                return false;
            };
            let state = session.state();
            let (Ok(request), Ok(wall)) = (clock.now(), wall_millis()) else {
                return false;
            };
            let now = request.max(wall);
            state.epoch == epoch
                && state.require_live_fence(now).is_ok()
                && state.attachments.accepts_effects()
                && state.attachments.generation_for(
                    id,
                    connection.principal(),
                    &AttachMode::Controller,
                ) == Some(generation)
                && connection.check_live(now).is_ok()
        })
    }
}
