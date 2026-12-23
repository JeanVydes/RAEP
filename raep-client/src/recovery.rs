//! Explicit reconciliation; no effect is automatically retried on reconnect.
use crate::*;
use raep_types::*;
use std::collections::BTreeMap;

/// Original request and negotiated context retained when its outcome is unknown.
/// Treat the payload as private application data. Absence of an answer is not
/// evidence that execution never started.
pub struct Unanswered<D: Domain> {
    envelope: Envelope<Request<D>>,
    session: Option<SessionId>,
    guarantee: Option<Idempotency>,
}
impl<D: Domain> std::fmt::Debug for Unanswered<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Unanswered")
            .field("id", self.id())
            .field("kind", &self.request().frame_kind())
            .finish_non_exhaustive()
    }
}
impl<D: Domain> Unanswered<D> {
    pub(crate) fn capture(
        envelope: &Envelope<Request<D>>,
        binding: Option<&Attachment>,
        contracts: &BTreeMap<OperationContractId, Idempotency>,
    ) -> Self {
        let guarantee = match &envelope.message {
            Request::Invoke(request) => contracts.get(&request.contract).copied(),
            _ => None,
        };
        Self {
            envelope: envelope.clone(),
            session: binding.map(|b| b.session.clone()),
            guarantee,
        }
    }
    /// Correlation ID of the original attempt.
    pub fn id(&self) -> &FrameId {
        &self.envelope.header.id
    }
    /// Typed original semantics, for inspection or host-side reconciliation.
    pub fn request(&self) -> &Request<D> {
        &self.envelope.message
    }
    /// Session in which the original request was issued, if attached.
    pub fn session(&self) -> Option<&SessionId> {
        self.session.as_ref()
    }
}

impl<D: Domain, C: Carrier<D>> Client<D, C> {
    /// Drain uncertainty from earlier connections, and from the current one
    /// only if it is no longer usable. Live correlations remain intact.
    pub fn take_unresolved_requests(&mut self) -> Vec<Unanswered<D>> {
        let mut values = std::mem::take(&mut self.requests.previous);
        if self.state != State::Open {
            values.extend(std::mem::take(&mut self.requests.pending).into_values());
        }
        values
    }

    /// Recover an explicit, idempotent extension call after rediscovery on
    /// the **same authenticated host and principal** within the retention
    /// window. The caller must re-establish those conditions; connection IDs
    /// are not credentials. Reuses the exact invocation, target and content,
    /// replacing only the frame identity, timestamp and authorized attachment.
    ///
    /// # Errors
    /// Unknown, changed, non-idempotent and cross-session contracts require
    /// reconciliation rather than replay. A transport fault remains ambiguous.
    pub async fn recover_invocation(
        &mut self,
        original: &Unanswered<D>,
        timestamp: i64,
    ) -> Result<FrameId, SendError<C::Error>> {
        let binding = self.attachment().ok_or(ClientError::Attachment)?;
        let Request::Invoke(request) = original.request() else {
            return Err(ClientError::Reconcile.into());
        };
        if original.session() != Some(&binding.session)
            || !matches!(
                original.guarantee,
                Some(Idempotency::Natural | Idempotency::RequestId)
            )
            || self.contracts.get(&request.contract).copied() != original.guarantee
        {
            return Err(ClientError::Reconcile.into());
        }
        let mut next = request.clone();
        next.attachment = binding.attachment.clone();
        self.send(Envelope::new(
            FrameId::generate(),
            timestamp,
            (),
            Request::Invoke(next),
        ))
        .await
    }

    /// Replace a carrier under the same authenticated principal, negotiate
    /// anew and request an existing session from the last confirmed position.
    /// Wait for the correlated attached response before issuing more effects.
    /// Never creates a session or autonomously resends earlier work.
    ///
    /// # Errors
    /// Rejects mismatched targets, shutdown or a full uncertainty window
    /// before closing the old carrier. A cancelled attempt leaves I/O disabled.
    pub async fn reconnect(
        &mut self,
        mut carrier: C,
        mut attach: AttachRequest<D>,
        timestamp: i64,
    ) -> Result<FrameId, ReconnectError<C::Error>> {
        if matches!(self.state, State::Closing | State::Closed) {
            return Err(ClientError::Shutdown.into());
        }
        let SessionTarget::Existing(target) = &attach.target else {
            return Err(ClientError::Attachment.into());
        };
        if self.binding.as_ref().is_some_and(|b| &b.session != target) {
            return Err(ClientError::Attachment.into());
        }
        if self
            .requests
            .previous
            .len()
            .saturating_add(self.requests.pending.len())
            > self.capacity
        {
            return Err(ClientError::RecoveryFull.into());
        }
        self.state = State::Disconnected;
        if let Some(previous) = &mut self.carrier {
            previous
                .shutdown()
                .await
                .map_err(ReconnectError::PreviousCarrier)?;
        }
        self.carrier = None;
        let handshake = negotiate(&mut carrier, &self.offer).await?;
        self.tracker.replace_stream()?;
        attach.after = self.cursor();
        self.requests
            .previous
            .extend(std::mem::take(&mut self.requests.pending).into_values());
        self.handshake = handshake;
        self.binding = None;
        self.interrupted = false;
        self.draining = false;
        self.last_ack = None;
        self.replay = None;
        self.contracts.clear();
        self.carrier = Some(carrier);
        self.state = State::Open;
        let envelope = Envelope::new(FrameId::generate(), timestamp, (), Request::Attach(attach));
        Ok(self.send(envelope).await?)
    }
}
