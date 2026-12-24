//! Ordered transport controls. They never share the host invocation path.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use raep_ports::{Authorizer, ScopeCheck};
use raep_types::{
    AttachmentId, Control, Domain, Envelope, Event, ProtocolError, ResourceRef, Scope,
    StandardScope, StreamPosition,
};

use crate::{connection::ConnectionContext, server::ProtocolServer, ServerError};

impl<D: Domain> ProtocolServer<D> {
    /// Apply a control frame from a negotiated caller. The carrier correlates
    /// an error to the control frame; successful ACKs need no response.
    ///
    /// # Errors
    ///
    /// Rejects controls for a different, stale or unauthorized attachment.
    pub async fn control<A: Authorizer<D::Resource> + Sync>(
        &self,
        connection: &ConnectionContext,
        frame: Envelope<Control>,
        authorizer: &A,
        now_millis: i64,
    ) -> Result<(), ProtocolError> {
        self.control_inner(connection, frame.message, authorizer, now_millis)
            .await
            .map_err(ServerError::protocol_error)
    }

    async fn control_inner<A: Authorizer<D::Resource> + Sync>(
        &self,
        connection: &ConnectionContext,
        control: Control,
        authorizer: &A,
        now: i64,
    ) -> Result<(), ServerError> {
        self.validate_connection(connection, now)?;
        let attachment = match &control {
            Control::Ack(ack) => &ack.attachment,
            Control::Replay(replay) => &replay.attachment,
            Control::Heartbeat(_) => return Ok(()),
            Control::DeliveryInterrupted(_) => {
                return Err(ServerError::Wire(ProtocolError::new(
                    raep_types::ErrorCode::Standard(
                        raep_types::StandardErrorCode::ProtocolViolation,
                    ),
                    "delivery interruption is server-only",
                )));
            }
            Control::Hello(_) | Control::Negotiate(_) | Control::Welcome(_) => {
                return Err(ServerError::InvalidFrame(
                    "handshake control after negotiation".into(),
                ));
            }
        };
        let (session, generation) = self.find_binding(connection, attachment)?;
        self.authorize_observation(authorizer, connection, session.id())
            .await?;
        self.prepare_session(&session).await?;
        self.validate_connection(connection, wall_millis()?)?;
        let mut state = session.state();
        state.require_live_fence(wall_millis()?)?;
        if state
            .attachments
            .mode_for_generation(attachment, connection.principal(), generation)
            .is_none()
        {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        let state = &mut *state;
        match control {
            Control::Ack(ack) => state
                .delivery
                .acknowledge(
                    &state.attachments,
                    &ack.attachment,
                    generation,
                    &ack.position,
                )
                .map_err(ServerError::Wire),
            Control::Replay(replay) => {
                state
                    .delivery
                    .replay(
                        &mut state.attachments,
                        &replay.attachment,
                        generation,
                        replay.after.as_ref(),
                    )
                    .map_err(ServerError::Wire)?;
                session.wake();
                Ok(())
            }
            Control::Hello(_)
            | Control::Negotiate(_)
            | Control::Welcome(_)
            | Control::DeliveryInterrupted(_)
            | Control::Heartbeat(_) => {
                Err(ServerError::InvalidFrame("unexpected bound control".into()))
            }
        }
    }

    /// Read ordered events under the current authorization and attachment.
    /// This does not advance the emitted cursor.
    ///
    /// # Errors
    ///
    /// Rejects stale authority, a replay gap or an ineffective page bound.
    pub async fn next_events<A: Authorizer<D::Resource> + Sync>(
        &self,
        connection: &ConnectionContext,
        attachment: &AttachmentId,
        authorizer: &A,
        max_items: usize,
    ) -> Result<Vec<Envelope<Event<D>>>, ProtocolError> {
        self.events_inner(connection, attachment, authorizer, max_items)
            .await
            .map_err(ServerError::protocol_error)
    }

    async fn events_inner<A: Authorizer<D::Resource> + Sync>(
        &self,
        connection: &ConnectionContext,
        attachment: &AttachmentId,
        authorizer: &A,
        max_items: usize,
    ) -> Result<Vec<Envelope<Event<D>>>, ServerError> {
        if max_items == 0 || max_items > self.config().replay.events.get() {
            return Err(ServerError::InvalidFrame("invalid event limit".into()));
        }
        self.validate_connection(connection, wall_millis()?)?;
        let (session, generation) = self.find_binding(connection, attachment)?;
        // Register before polling the replay window so a concurrent publish
        // cannot vanish between a failed read and the next wait.
        loop {
            let notified = session.ready().notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            self.authorize_observation(authorizer, connection, session.id())
                .await?;
            self.validate_connection(connection, wall_millis()?)?;
            self.prepare_session(&session).await?;
            self.watch_pending(&session)?;
            let (events, mode, closed) = {
                let state = session.state();
                let mode = state
                    .attachments
                    .mode_for_generation(attachment, connection.principal(), generation)
                    .ok_or(ServerError::NotAuthorizedAttachment)?;
                let events = state
                    .delivery
                    .events(&state.attachments, attachment, generation, max_items)
                    .map_err(ServerError::Wire)?;
                if events.is_empty() && !state.uncertain.is_empty() {
                    return Err(ServerError::Indeterminate);
                }
                let drained = state.attachments.is_closed()
                    && state.starting == 0
                    && state.pending.is_empty();
                (events, mode, drained)
            };
            if !events.is_empty() {
                let mut projected = Vec::with_capacity(events.len());
                for event in events {
                    projected.push(
                        self.project_event(authorizer, connection, session.id(), &mode, event)
                            .await?,
                    );
                }
                self.validate_connection(connection, wall_millis()?)?;
                let state = session.state();
                state.require_live_fence(wall_millis()?)?;
                let current = state
                    .attachments
                    .mode_for_generation(attachment, connection.principal(), generation)
                    .ok_or(ServerError::NotAuthorizedAttachment)?;
                if current == mode {
                    return Ok(projected);
                }
                // A replacement during authorization invalidated disclosure
                // decisions for the previous role. Reevaluate as an observer.
                continue;
            }
            if closed {
                return Ok(events);
            }
            // Notify on new journal events, reassignment or detach. A deadline
            // recheck also prevents indefinitely retaining an expired stream.
            tokio::select! {
                () = &mut notified => {},
                () = tokio::time::sleep(Duration::from_secs(1)) => {},
            }
        }
    }

    /// Record the position that the carrier actually emitted, not an ACK of
    /// receipt or processing by the peer.
    ///
    /// # Errors
    ///
    /// Rejects stale authority, a position from the wrong stream, or a gap.
    pub fn record_emitted(
        &self,
        connection: &ConnectionContext,
        attachment: &AttachmentId,
        position: &StreamPosition,
    ) -> Result<(), ProtocolError> {
        let result = (|| {
            let now_millis = wall_millis()?;
            self.validate_connection(connection, now_millis)?;
            let (session, generation) = self.find_binding(connection, attachment)?;
            let mut state = session.state();
            state.require_live_fence(now_millis)?;
            if state
                .attachments
                .mode_for_generation(attachment, connection.principal(), generation)
                .is_none()
            {
                return Err(ServerError::NotAuthorizedAttachment);
            }
            let state = &mut *state;
            state
                .delivery
                .record_emitted(&mut state.attachments, attachment, generation, position)
                .map_err(ServerError::Wire)
        })();
        result.map_err(ServerError::protocol_error)
    }

    async fn authorize_observation<A: Authorizer<D::Resource> + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        session: &raep_types::SessionId,
    ) -> Result<(), ServerError> {
        self.authorize(
            authorizer,
            connection,
            &ScopeCheck {
                scope: Scope::Standard(StandardScope::Observe),
                resource: ResourceRef::Session(session.clone()),
                operation: None,
            },
        )
        .await
    }
}

pub(crate) fn wall_millis() -> Result<i64, ServerError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ServerError::AuthorizationFailed)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| ServerError::AuthorizationFailed)
}
