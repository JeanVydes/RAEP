//! The typed request path shared by every carrier: authority, admission,
//! runtime invocation, settlement and correlated output.

use std::time::Instant;

use raep_ports::{Authorization, Authorizer, ScopeCheck};
use raep_types::{AttachMode, Correlation, Envelope, FrameId, Request, ResourceRef, Response};

use crate::{
    bounds::ReplyLimit,
    connection::ConnectionContext,
    effects,
    request_policy::{self, PolicyError, RequestAuthority},
    server::ProtocolServer,
    session::Session,
    ServerError,
};

/// Releases the carrier's receive-order queue after admission but before the
/// host effect runs. Dropping it also releases rejected or cancelled frames.
pub struct AdmissionBarrier {
    release: Option<Box<dyn FnOnce() + Send + 'static>>,
}

impl AdmissionBarrier {
    /// Register a one-shot callback owned by this request.
    pub fn new(release: impl FnOnce() + Send + 'static) -> Self {
        Self {
            release: Some(Box::new(release)),
        }
    }

    pub(crate) fn release(&mut self) {
        if let Some(action) = self.release.take() {
            action();
        }
    }
}

impl Drop for AdmissionBarrier {
    fn drop(&mut self) {
        self.release();
    }
}

#[derive(Clone, Copy)]
pub(crate) struct RequestClock {
    base_millis: i64,
    started: Instant,
}

impl RequestClock {
    pub(crate) fn new(base_millis: i64) -> Self {
        Self {
            base_millis,
            started: Instant::now(),
        }
    }

    pub(crate) fn now(&self) -> Result<i64, ServerError> {
        let elapsed = i64::try_from(self.started.elapsed().as_millis())
            .map_err(|_| ServerError::AuthorizationFailed)?;
        self.base_millis
            .checked_add(elapsed)
            .ok_or(ServerError::AuthorizationFailed)
    }
}

pub(crate) struct DispatchTiming<'a> {
    pub(crate) clock: &'a RequestClock,
    pub(crate) reply: &'a ReplyLimit,
}

impl ProtocolServer {
    /// Execute a decoded typed request and return its correlated response.
    pub async fn dispatch<A: Authorizer + Sync>(
        &self,
        connection: &ConnectionContext,
        frame: Envelope<Request>,
        authorizer: &A,
        now_millis: i64,
    ) -> Envelope<Response> {
        self.dispatch_ordered(connection, frame, authorizer, now_millis, None)
            .await
    }

    /// Shared dispatcher with an optional carrier receive-order callback.
    pub async fn dispatch_ordered<A: Authorizer + Sync>(
        &self,
        connection: &ConnectionContext,
        frame: Envelope<Request>,
        authorizer: &A,
        now_millis: i64,
        barrier: Option<AdmissionBarrier>,
    ) -> Envelope<Response> {
        let read = crate::request_policy::is_query_only(&frame.message);
        let reply = ReplyLimit {
            request: frame.header.id,
            bytes: usize::try_from(self.config().connection.frame_bytes.get())
                .unwrap_or(usize::MAX),
        };
        let clock = RequestClock::new(now_millis);
        let delivery = self.invocation_delivery_authority(&frame.message);
        let result = self
            .dispatch_request(
                connection,
                frame.message,
                authorizer,
                &clock,
                &reply,
                barrier,
            )
            .await;
        let result = match (result, delivery) {
            (Ok(response @ Response::Invoked(_)), Some(authority)) => self
                .authorize_invocation_delivery(authorizer, connection, &authority, &clock)
                .await
                .map(|()| response),
            (result, _) => result,
        };
        // Never disclose a completed projection or receipt over a context
        // that expired or was released while the runtime was working.
        let result = result.and_then(|response| {
            self.validate_connection(connection, clock.now()?)?;
            Ok(response)
        });
        let response = result.unwrap_or_else(|error| Response::Rejected(error.protocol_error()));
        let mut output = Envelope::new(
            FrameId::generate(),
            clock.now().unwrap_or(now_millis),
            Correlation {
                request: reply.request,
            },
            response,
        );
        if crate::encoded_size(&output, reply.bytes).is_none() {
            let error = if read {
                ServerError::TaskLimit
            } else {
                ServerError::Indeterminate
            };
            output.message = Response::Rejected(error.protocol_error());
        }
        output
    }

    async fn dispatch_request<A: Authorizer + Sync>(
        &self,
        connection: &ConnectionContext,
        request: Request,
        authorizer: &A,
        clock: &RequestClock,
        reply: &ReplyLimit,
        mut barrier: Option<AdmissionBarrier>,
    ) -> Result<Response, ServerError> {
        self.validate_connection(connection, clock.now()?)?;
        effects::check_negotiated(&request, connection.capabilities()).map_err(
            |error| match error.into_response() {
                Response::Rejected(error) => ServerError::Wire(error),
                _ => ServerError::CapabilityRequired,
            },
        )?;
        let binding = request
            .attachment()
            .map(|id| self.find_binding(connection, id))
            .transpose()?;
        let contract = match &request {
            Request::Invoke(request) => self.runtime.operations().get(&request.contract),
            _ => None,
        };
        if contract.is_some_and(|desc| !desc.requires.is_subset(connection.capabilities())) {
            return Err(ServerError::CapabilityRequired);
        }
        let authority = request_policy::authority(
            &request,
            binding.as_ref().map(|(session, _)| session.id()),
            contract,
        )
        .map_err(policy_error)?;
        self.authorize(authorizer, connection, &authority.check)
            .await?;
        self.validate_connection(connection, clock.now()?)?;
        if let Some((session, generation)) = binding.as_ref() {
            self.require_mode(connection, session, *generation, &authority)?;
            self.require_bound_resource(connection, session.id(), &authority.check.resource)
                .await?;
            for part in effects::content_parts(&request) {
                self.require_content_binding(connection, session.id(), part, authorizer)
                    .await?;
            }
            self.validate_connection(connection, clock.now()?)?;
            self.require_mode(connection, session, *generation, &authority)?;
        }
        match request {
            Request::Discover(_) => {
                release(&mut barrier);
                self.discover(authorizer, connection).await
            }
            Request::Attach(request) => {
                self.attach_request(connection, request, clock, barrier)
                    .await
            }
            Request::Detach(request) => {
                let (session, generation) = binding.ok_or(ServerError::NotAuthorizedAttachment)?;
                self.detach_request(connection, &session, &request.attachment, generation, clock)?;
                release(&mut barrier);
                Ok(Response::Detached(request.attachment))
            }
            Request::Presentation(request) => {
                release(&mut barrier);
                self.present(authorizer, connection, request).await
            }
            Request::Resource(request) => {
                release(&mut barrier);
                self.resolve(connection, request).await
            }
            request => {
                let (session, generation) = binding.ok_or(ServerError::NotAuthorizedAttachment)?;
                self.dispatch_bound(
                    connection,
                    session,
                    generation,
                    request,
                    DispatchTiming { clock, reply },
                    barrier,
                )
                .await
            }
        }
    }

    pub(crate) async fn authorize<A: Authorizer + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        check: &ScopeCheck,
    ) -> Result<(), ServerError> {
        match authorizer
            .authorize(connection.principal(), check)
            .await
            .map_err(|_| ServerError::AuthorizationFailed)?
        {
            Authorization::Allowed => Ok(()),
            Authorization::Denied { .. } => Err(ServerError::Forbidden),
        }
    }

    pub(crate) fn require_mode(
        &self,
        connection: &ConnectionContext,
        session: &Session,
        generation: u64,
        authority: &RequestAuthority<'_>,
    ) -> Result<(), ServerError> {
        let attachment = authority
            .attachment
            .ok_or(ServerError::NotAuthorizedAttachment)?;
        let state = session.state();
        let mode = state
            .attachments
            .mode_for_generation(attachment, connection.principal(), generation)
            .ok_or(ServerError::NotAuthorizedAttachment)?;
        if authority.controller_required && mode != AttachMode::Controller {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        Ok(())
    }

    pub(crate) async fn require_bound_resource(
        &self,
        connection: &ConnectionContext,
        session: &raep_types::SessionId,
        resource: &ResourceRef,
    ) -> Result<(), ServerError> {
        let matches = match resource {
            ResourceRef::Session(address) => address == session,
            ResourceRef::Server => false,
            _ => {
                self.runtime
                    .resources()
                    .belongs_to(connection.principal(), session, resource)
                    .await?
            }
        };
        if matches {
            Ok(())
        } else {
            Err(ServerError::ResourceUnavailable)
        }
    }
}

pub(crate) fn release(barrier: &mut Option<AdmissionBarrier>) {
    if let Some(mut barrier) = barrier.take() {
        barrier.release();
    }
}

fn policy_error(error: PolicyError) -> ServerError {
    match error {
        PolicyError::AttachmentRequired => ServerError::NotAuthorizedAttachment,
        PolicyError::ObserverCannotCreate => ServerError::Forbidden,
        PolicyError::UnknownContract => ServerError::ResourceUnavailable,
    }
}
