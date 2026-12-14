//! Request-local evidence for an interaction responder. Not a wire credential.
use super::{InvocationContext, RuntimeFuture};
use raep_types::{AttachmentId, InteractionAnswer, InteractionId, SessionId};
use std::sync::Arc;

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
    check: Arc<dyn Fn(&AttachmentId) -> bool + Send + Sync>,
}

impl ControllerLease {
    /// For trusted dispatchers. Bind the check to the exact admitted session,
    /// principal, connection and attachment generation, not the latest owner.
    /// Constructing an object does not establish authority.
    pub fn new(
        session: SessionId,
        attachment: AttachmentId,
        check: impl Fn(&AttachmentId) -> bool + Send + Sync + 'static,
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

    /// Recheck immediately before a protected effect, including after waits.
    /// A false result forbids relying on this response for that effect.
    /// No protocol lock survives this call. A true result is a point-in-time
    /// observation: control may change before an external write. A host needing
    /// atomic exclusion must fence the effect itself or decline the operation.
    pub fn is_current(&self) -> bool {
        (self.check)(&self.attachment)
    }
}

/// Concurrent response delivery under [`RuntimeFuture`] effect rules.
pub trait InteractionAccess: Send + Sync {
    /// Hands over one response. The host checks the session and caller against the pending interaction and any retained receipt.
    fn respond<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        session: &'a SessionId,
        interaction: &'a InteractionId,
        answer: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()>;

    /// Handle a response with live evidence of its admitting controller.
    /// The default preserves the existing admission-only contract. Hosts that
    /// require live authority must override this method, reject unbound calls
    /// to [`Self::respond`], and recheck [`ControllerLease::is_current`] at use.
    /// No lease is synthesized for replays, recovery, or client tool results.
    fn respond_with_controller<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        session: &'a SessionId,
        interaction: &'a InteractionId,
        answer: InteractionAnswer,
        _controller: ControllerLease,
    ) -> RuntimeFuture<'a, ()> {
        self.respond(ctx, session, interaction, answer)
    }
}
