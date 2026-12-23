//! Request-local evidence for an interaction responder. Not a wire credential.
use super::{InvocationContext, RuntimeFuture};
use raep_types::{AttachmentId, Domain, InteractionId, SessionId};
use std::sync::Arc;

/// Which transition the trusted dispatcher must perform.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ControllerCheck {
    /// Diagnostic only; never consume or authorize a decision.
    Inspect,
    /// Validate and consume the shared response window as one ordered step.
    AdmitOnce,
}

/// Evidence of exactly one local admission. Not clonable, serializable,
/// transferable authority, or proof of any external effect. Dropping it
/// neither undoes the decision nor permits a second admission.
#[must_use]
pub struct ControllerAdmission {
    _private: (),
}

type Check = dyn Fn(&AttachmentId, ControllerCheck) -> bool + Send + Sync;

/// A live query about the controller that submitted **this response**.
/// It says nothing about the original submitter or who opened the interaction.
/// The host must independently validate its pending interaction and grants.
///
/// Cloning retains a query, not an attachment, connection, or right to act.
/// Accept evidence only from the trusted dispatcher, never from a plugin or
/// client. It is not a bearer token, durable receipt or proof of identity.
#[derive(Clone)]
pub struct ControllerLease {
    session: SessionId,
    attachment: AttachmentId,
    check: Arc<Check>,
}

impl ControllerLease {
    /// For trusted dispatchers. Bind the check to the exact admitted session,
    /// principal, connection and attachment generation, not the latest owner.
    /// Constructing an object does not establish authority. The dispatcher
    /// must serialize AdmitOnce with revocation and callback completion,
    /// and permit at most one success across all clones.
    pub fn new(
        session: SessionId,
        attachment: AttachmentId,
        check: impl Fn(&AttachmentId, ControllerCheck) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            session,
            attachment,
            check: Arc::new(check),
        }
    }

    /// Session of the admitted response.
    pub fn session(&self) -> &SessionId {
        &self.session
    }

    /// Responding attachment. Equality alone cannot identify a generation.
    pub fn attachment(&self) -> &AttachmentId {
        &self.attachment
    }

    /// Diagnostic only. Even a live controller can have a closed or consumed
    /// response window. Do not use this snapshot to authorize a later write.
    pub fn is_current(&self) -> bool {
        (self.check)(&self.attachment, ControllerCheck::Inspect)
    }

    /// Admit one local decision during [`InteractionAccess::respond_with_controller`].
    /// All clones share one opportunity. A stale binding, expired credential,
    /// lost local fence, previous admission or ended callback yields `None`.
    /// Concurrent revocation may conservatively deny admission. Success is
    /// ordered before a later takeover; it does not block that takeover.
    /// The RAEP server linearizes success at the time sample inside the
    /// session critical section. Expiry and the locally known fence are
    /// evaluated at that point, not when this function returns. A later
    /// monotonic connection check must still succeed before the single
    /// decision is recorded under that lock.
    ///
    /// First reserve the exact pending interaction for this principal, session
    /// and operation and validate host policy and challenge expiry. Under the
    /// host's short per-key guard call this method. After any wait (including
    /// this call), recheck the host deadline before the infallible local
    /// transition. If expired, discard the admission without an effect. Release
    /// the guard before any external work. Do not delegate admission to a task
    /// that can race the response callback's return.
    /// No protocol lock survives this call. The host remains responsible for
    /// deduplication and for a durable fence/CAS in the transaction that commits
    /// an external effect. Local admission cannot establish distributed ownership.
    pub fn try_admit_once(&self) -> Option<ControllerAdmission> {
        (self.check)(&self.attachment, ControllerCheck::AdmitOnce)
            .then_some(ControllerAdmission { _private: () })
    }
}

/// Concurrent response delivery under [`RuntimeFuture`] effect rules.
pub trait InteractionAccess<D: Domain>: Send + Sync {
    /// Hands over one response. The host checks the session and caller against
    /// the pending interaction and any retained receipt.
    fn respond<'a>(
        &'a self,
        ctx: &'a InvocationContext<D::Resource>,
        session: &'a SessionId,
        interaction: &'a InteractionId,
        answer: D::InteractionAnswer,
    ) -> RuntimeFuture<'a, ()>;

    /// Handle a response with live evidence of its admitting controller.
    /// The default preserves the admission-only contract. Hosts that
    /// require live authority must override this method, reject unbound calls
    /// to [`Self::respond`], and use [`ControllerLease::try_admit_once`]
    /// before accepting the decision. Return an error if admission fails;
    /// report an unknown outcome rather than rejecting an uncertain effect.
    /// The dispatcher closes the window when it observes callback completion
    /// (including success) or cancellation, before settling the receipt.
    /// No lease is synthesized for replays, recovery, or client tool results.
    fn respond_with_controller<'a>(
        &'a self,
        ctx: &'a InvocationContext<D::Resource>,
        session: &'a SessionId,
        interaction: &'a InteractionId,
        answer: D::InteractionAnswer,
        _controller: ControllerLease,
    ) -> RuntimeFuture<'a, ()> {
        self.respond(ctx, session, interaction, answer)
    }
}
