//! Shared adapters. All bindings retain authority in the protocol server.
use axum::http::{HeaderMap, StatusCode};
use raep_ports::{Authentication, Authenticator};
use raep_server::{ConnectionContext, ProtocolServer};
use raep_transport::{SseCodec, WebSocketCodec};
use raep_types::{
    ConnectionId, Control, Correlation, Domain, Envelope, ErrorCode, Frame, FrameId, ProtocolError,
    Response, StandardErrorCode as Code,
};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// A clonable deployment handle without a global dispatcher lock.
pub type Shared<D, A, U> = Arc<SharedState<D, A, U>>;

/// Composition of authenticated transport adapters and one shared server.
pub struct SharedState<D: Domain, A, U> {
    pub(crate) server: ProtocolServer<D>,
    readers: std::sync::Mutex<std::collections::BTreeSet<raep_types::AttachmentId>>,
    pub(crate) authorizer: A,
    authenticator: U,
    pub(crate) cookie_sessions: Option<crate::cookie_auth::CookieSessions>,
    pub(crate) codec: WebSocketCodec,
    pub(crate) sse: SseCodec,
    pub(crate) frame_bytes: usize,
    pub(crate) event_batch_limit: usize,
}

impl<D: Domain, A, U> SharedState<D, A, U> {
    /// Binds carrier limits to the exact configuration behind the Hello.
    pub fn with_server(
        server: ProtocolServer<D>,
        authorizer: A,
        authenticator: U,
        event_batch_limit: usize,
    ) -> Result<Self, &'static str> {
        if event_batch_limit == 0 {
            return Err("event batch size must be positive");
        }
        let frame_bytes = usize::try_from(server.config().connection.frame_bytes.get())
            .map_err(|_| "frame limit exceeds address space")?;
        let event_batch_limit = event_batch_limit.min(server.config().replay.events.get());
        Ok(Self {
            server,
            readers: Default::default(),
            authorizer,
            authenticator,
            cookie_sessions: None,
            frame_bytes,
            event_batch_limit,
            codec: WebSocketCodec::new(frame_bytes),
            sse: SseCodec::with_limit(frame_bytes),
        })
    }
    /// Enables opt-in browser session cookie authentication on this state.
    pub fn with_cookie_sessions(mut self, policy: crate::cookie_auth::CookieSessionPolicy) -> Self {
        self.cookie_sessions = Some(crate::cookie_auth::CookieSessions::new(policy));
        self
    }

    /// Shared protocol server, including the canonical authority registry.
    pub fn server(&self) -> &ProtocolServer<D> {
        &self.server
    }

    pub(crate) fn negotiate(
        &self,
        identity: Authentication,
        control: Envelope<Control>,
    ) -> Result<(ConnectionContext, Frame<D>), ProtocolError> {
        let Control::Negotiate(offer) = control.message else {
            return Err(failure(Code::ProtocolViolation, "expected negotiation"));
        };
        let (context, welcome) = self
            .server
            .negotiate(identity, offer, now())
            .map_err(|e| connection_error(&e))?;
        let frame = Envelope::new(FrameId::generate(), now(), (), Control::Welcome(welcome));
        Ok((context, Frame::Control(frame)))
    }

    pub(crate) fn connection(
        &self,
        identity: &Authentication,
        headers: &HeaderMap,
    ) -> Result<ConnectionContext, ProtocolError> {
        let raw = header(headers, "x-raep-connection-id")?
            .ok_or_else(|| failure(Code::Unauthorized, "connection required"))?;
        let id = ConnectionId::new(raw)
            .map_err(|_| failure(Code::MalformedRequest, "invalid connection"))?;
        self.server
            .connection(&id, identity, now())
            .map_err(|e| connection_error(&e))
    }
}

impl<D: Domain, A, U: Authenticator> SharedState<D, A, U> {
    pub(crate) async fn authenticate_bearer(
        &self,
        headers: &HeaderMap,
    ) -> Result<Authentication, ProtocolError> {
        let denied = || failure(Code::Unauthorized, "authentication required");
        let credential = crate::auth::bearer_credential(header(headers, "authorization")?)
            .map_err(|_| denied())?;
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            self.authenticator.authenticate(credential),
        )
        .await
        .map_err(|_| failure(Code::Timeout, "authentication timed out"))?
        .map_err(|_| denied())?;
        if result
            .expires_at_millis
            .is_some_and(|expiry| expiry <= now())
        {
            return Err(denied());
        }
        Ok(result)
    }

    pub(crate) async fn authenticate_with_session(
        &self,
        headers: &HeaderMap,
    ) -> Result<(Authentication, Option<crate::cookie_auth::SessionKey>), ProtocolError> {
        if headers.contains_key(axum::http::header::AUTHORIZATION) {
            return Ok((self.authenticate_bearer(headers).await?, None));
        }
        if let Some(sessions) = &self.cookie_sessions {
            if let Some((key, identity)) = sessions.authenticate(headers)? {
                return Ok((identity, Some(key)));
            }
        }
        Err(failure(Code::Unauthorized, "authentication required"))
    }

    pub(crate) async fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> Result<Authentication, ProtocolError> {
        self.authenticate_with_session(headers)
            .await
            .map(|(identity, _)| identity)
    }
}

pub(crate) fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

pub(crate) fn header<'a>(
    headers: &'a HeaderMap,
    name: &str,
) -> Result<Option<&'a str>, ProtocolError> {
    let mut values = headers.get_all(name).iter();
    let field = values.next();
    if values.next().is_some() {
        return Err(failure(Code::MalformedRequest, "duplicate header"));
    }
    field
        .map(|h| {
            h.to_str()
                .map_err(|_| failure(Code::MalformedRequest, "malformed header"))
        })
        .transpose()
}

pub(crate) fn failure(code: Code, message: &str) -> ProtocolError {
    ProtocolError::new(ErrorCode::Standard(code), message)
}
pub(crate) fn reject<D: Domain>(id: FrameId, error: ProtocolError) -> Frame<D> {
    Frame::Response(Envelope::new(
        FrameId::generate(),
        now(),
        Correlation { request: id },
        Response::Rejected(error),
    ))
}

pub(crate) fn connection_error(err: &raep_server::ConnectionError) -> ProtocolError {
    use raep_server::ConnectionError::*;
    match err {
        Capacity | OfferTooLarge => failure(Code::ResourceExhausted, "connection limit exceeded"),
        IdentityConflict => failure(Code::Conflict, "connection identity conflict"),
        DomainMismatch => failure(
            Code::CapabilityRequired,
            "domain vocabulary is not compatible",
        ),
        Expired | PrincipalMismatch | Revoked | Unknown => {
            failure(Code::Unauthorized, "invalid or expired connection")
        }
    }
}

pub(crate) fn status(error: &ProtocolError) -> StatusCode {
    match &error.code {
        ErrorCode::Extension(_) => StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::Standard(code) => match code {
            Code::MalformedRequest | Code::ProtocolViolation => StatusCode::BAD_REQUEST,
            Code::Unauthorized => StatusCode::UNAUTHORIZED,
            Code::Forbidden => StatusCode::FORBIDDEN,
            Code::NotFound => StatusCode::NOT_FOUND,
            Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
            Code::BackendFailure => StatusCode::BAD_GATEWAY,
            Code::Timeout => StatusCode::GATEWAY_TIMEOUT,
            Code::Conflict | Code::Indeterminate | Code::ReplayUnavailable | Code::Cancelled => {
                StatusCode::CONFLICT
            }
            Code::InvalidPrecondition => StatusCode::PRECONDITION_FAILED,
            Code::Unsupported | Code::CapabilityRequired => StatusCode::UNPROCESSABLE_ENTITY,
        },
    }
}

/// Exclusive physical consumer, never an authority record. Removing a stream
/// does not detach the logical attachment, acknowledge events or cancel work.
pub(crate) struct Reader<D: Domain, A, U> {
    owner: Shared<D, A, U>,
    pub(crate) id: raep_types::AttachmentId,
}
impl<D: Domain, A, U> Reader<D, A, U> {
    pub(crate) fn claim(
        owner: &Shared<D, A, U>,
        id: raep_types::AttachmentId,
    ) -> Result<Self, ProtocolError> {
        if !owner
            .readers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.clone())
        {
            return Err(failure(Code::Conflict, "attachment already has a reader"));
        }
        Ok(Self {
            owner: Arc::clone(owner),
            id,
        })
    }
}
impl<D: Domain, A, U> Drop for Reader<D, A, U> {
    fn drop(&mut self) {
        self.owner
            .readers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.id);
    }
}
