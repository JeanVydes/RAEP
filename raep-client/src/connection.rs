//! Executor-independent, single-reader connection and checked negotiation.
use crate::*;
use raep_types::*;
use std::{collections::BTreeMap, future::Future};

/// An exclusive bidirectional connection. Implementations bound frame bytes,
/// traversal, waiting time and buffers, reject incompatible wire versions and
/// close resources on drop. Assume cancellation invalidates the generation
/// unless using [Client::receive_selectable] on a [CancelSafeRead] carrier.
pub trait Carrier<D: Domain> {
    /// Transport-specific typed failure.
    type Error: std::error::Error + Send + Sync + 'static;
    /// Hand one complete frame to the peer; no automatic effect replay.
    fn send(&mut self, frame: Frame<D>) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Read one validated frame, returning None at end of stream.
    fn recv(&mut self) -> impl Future<Output = Result<Option<Frame<D>>, Self::Error>> + Send;
    /// Close the connection. Must be safe to retry after cancellation.
    fn shutdown(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async { Ok(()) }
    }
}

/// Opt-in contract for carriers whose pending [Carrier::recv] may be dropped.
///
/// After cancellation, sending must remain usable and the next read must
/// continue the same ordered stream without losing or duplicating a frame.
/// Keep partial decoding, buffered bytes and outstanding read deadlines in
/// the carrier, not solely in the dropped future. Repeated cancellations
/// must not silently extend a deadline or abandon an in-progress frame.
///
/// This is a behavioral promise, not a Rust memory-safety requirement.
/// It makes no guarantee about cancelled writes, negotiation or shutdown.
pub trait CancelSafeRead<D: Domain>: Carrier<D> {}

/// Both offers are checked against the server's effective result.
#[derive(Clone, Debug)]
pub struct Handshake {
    /// Operational information and actual server limits.
    pub hello: Hello,
    /// Negotiated connection identity and options; not authorization.
    pub welcome: Welcome,
}

/// Establishment failure. No application request has been sent.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError<E: std::error::Error> {
    /// Connecting or negotiating failed in the carrier.
    #[error("carrier failed: {0}")]
    Carrier(E),
    /// Peer skipped mandatory negotiation.
    #[error("missing or inconsistent hello/welcome")]
    Negotiation,
    /// Local limits are invalid.
    #[error(transparent)]
    Client(#[from] ClientError),
}

pub(crate) async fn negotiate<D: Domain, C: Carrier<D>>(
    carrier: &mut C,
    offer: &Negotiate,
) -> Result<Handshake, ConnectError<C::Error>> {
    let Some(Frame::Control(Envelope {
        message: Control::Hello(hello),
        ..
    })) = carrier.recv().await.map_err(ConnectError::Carrier)?
    else {
        return Err(ConnectError::Negotiation);
    };
    if hello.limits.max_frame_bytes == 0 {
        return Err(ConnectError::Negotiation);
    }
    let control = Envelope::new(
        FrameId::generate(),
        timestamp()?,
        (),
        Control::Negotiate(offer.clone()),
    );
    carrier
        .send(control.into())
        .await
        .map_err(ConnectError::Carrier)?;
    let Some(Frame::Control(Envelope {
        message: Control::Welcome(welcome),
        ..
    })) = carrier.recv().await.map_err(ConnectError::Carrier)?
    else {
        return Err(ConnectError::Negotiation);
    };
    let selected = &welcome.capabilities;
    if selected.negotiate(selected, &hello.capabilities) != *selected
        || selected.negotiate(selected, &offer.capabilities) != *selected
    {
        return Err(ConnectError::Negotiation);
    }
    Ok(Handshake { hello, welcome })
}

fn timestamp() -> Result<i64, ClientError> {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| ClientError::Protocol)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| ClientError::Protocol)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum State {
    Open,
    Disconnected,
    Closing,
    Closed,
}

/// One negotiated logical stream over an owned carrier. The client never
/// resubmits ambiguous effects automatically.
pub struct Client<D: Domain, C: Carrier<D>> {
    pub(crate) carrier: Option<C>,
    pub(crate) handshake: Handshake,
    pub(crate) offer: Negotiate,
    pub(crate) state: State,
    pub(crate) requests: Requests<D>,
    pub(crate) tracker: StreamTracker<D>,
    pub(crate) capacity: usize,
    pub(crate) binding: Option<Attachment>,
    pub(crate) interrupted: bool,
    pub(crate) draining: bool,
    pub(crate) last_ack: Option<StreamPosition>,
    pub(crate) replay: Option<FrameId>,
    pub(crate) contracts: BTreeMap<OperationContractId, Idempotency>,
}

/// A typed frame and independent correlation/delivery outcomes. Apply an
/// event only on [Delivery::Deliver], then call [Client::confirm_processed].
#[derive(Debug)]
pub struct Processed<D: Domain> {
    /// Original frame, including typed gap details and correlation.
    pub frame: Frame<D>,
    /// Whether a pending request was answered or merely referenced.
    pub correlation: Correlated,
    /// Consumer action for the stream.
    pub delivery: Delivery,
    /// Stream generation this delivery belongs to.
    pub generation: u64,
}

impl<D: Domain, C: Carrier<D>> Client<D, C> {
    /// Negotiate, retaining at most `capacity` requests and observations each.
    /// # Errors
    /// Rejects zero capacity, invalid negotiation and transport errors.
    pub async fn connect(
        mut carrier: C,
        offer: Negotiate,
        capacity: usize,
    ) -> Result<Self, ConnectError<C::Error>> {
        let tracker = StreamTracker::new(None, capacity)?;
        let handshake = negotiate(&mut carrier, &offer).await?;
        Ok(Self {
            carrier: Some(carrier),
            handshake,
            offer,
            state: State::Open,
            requests: Requests::default(),
            tracker,
            capacity,
            binding: None,
            interrupted: false,
            draining: false,
            last_ack: None,
            replay: None,
            contracts: BTreeMap::new(),
        })
    }
    /// Server limits and negotiated mechanisms for this generation.
    pub fn handshake(&self) -> &Handshake {
        &self.handshake
    }
    /// Active server-issued binding, absent before successful attachment.
    pub fn attachment(&self) -> Option<&Attachment> {
        self.binding.as_ref().filter(|_| self.state == State::Open)
    }
    /// The peer stopped the reader, not the execution or logical attachment.
    /// Explicit cancellation and detach remain available. To resume, detach
    /// and attach at an authoritative cursor, or reconnect under fresh authority.
    pub fn delivery_interrupted(&self) -> bool {
        self.interrupted
    }

    /// Last position applied by the application; never merely received.
    pub fn cursor(&self) -> Option<StreamPosition> {
        self.tracker.cursor()
    }
    /// Number of responses still awaited on this connection.
    pub fn pending(&self) -> usize {
        if self.state == State::Open {
            self.requests.pending.len()
        } else {
            0
        }
    }
    /// Release an abandoned correlation without implying cancellation.
    pub fn forget(&mut self, id: &FrameId) -> bool {
        self.requests.pending.remove(id).is_some()
    }
    /// Whether the carrier has finished closing permanently.
    pub fn is_shutdown(&self) -> bool {
        self.state == State::Closed
    }

    pub(crate) fn ready(&self) -> Result<(), ClientError> {
        match self.state {
            State::Open => Ok(()),
            State::Disconnected => Err(ClientError::NotConnected),
            State::Closing | State::Closed => Err(ClientError::Shutdown),
        }
    }
    /// Send discovery, attachment or an explicit typed agent request. A failed
    /// or cancelled send is potentially ambiguous and forces reconnection.
    /// # Errors
    /// Refuses duplicate IDs, full windows, absent options, wrong bindings and I/O failures.
    pub async fn send(
        &mut self,
        envelope: Envelope<Request<D>>,
    ) -> Result<FrameId, SendError<C::Error>> {
        self.ready()?;
        self.requests
            .check(&envelope, self.capacity, self.binding.as_ref())?;
        if self.draining
            && envelope.message.attachment().is_some()
            && !matches!(
                envelope.message,
                Request::Detach(_)
                    | Request::Resource(_)
                    | Request::Presentation(_)
                    | Request::Close(_)
            )
        {
            return Err(ClientError::Attachment.into());
        }
        if self.interrupted
            && envelope.message.attachment().is_some()
            && !matches!(
                envelope.message,
                Request::Detach(_) | Request::Cancel(_) | Request::Close(_)
            )
        {
            return Err(ClientError::Attachment.into());
        }
        self.check_capability(envelope.message.required_standard_capability())?;
        if let Request::RespondInteraction(response) = &envelope.message {
            let capabilities = &self.handshake.welcome.capabilities;
            if !D::interaction_answer_supported(&response.answer, capabilities)
                || (D::interaction_answer_route(&response.answer) == InteractionRoute::ClientTools
                    && !capabilities.contains(StandardCapability::ClientTools))
            {
                return Err(ClientError::CapabilityRequired.into());
            }
        }
        let id = envelope.header.id.clone();
        let pending = Unanswered::capture(&envelope, self.binding.as_ref(), &self.contracts);
        self.requests.pending.insert(id.clone(), pending);
        self.write(envelope.into()).await?;
        Ok(id)
    }
    pub(crate) async fn write(&mut self, frame: Frame<D>) -> Result<(), SendError<C::Error>> {
        self.ready()?;
        self.state = State::Disconnected;
        self.carrier
            .as_mut()
            .ok_or(ClientError::NotConnected)?
            .send(frame)
            .await
            .map_err(SendError::Carrier)?;
        self.state = State::Open;
        Ok(())
    }
    pub(crate) fn check_capability(
        &self,
        required: Option<StandardCapability>,
    ) -> Result<(), ClientError> {
        if required.is_some_and(|c| !self.handshake.welcome.capabilities.contains(c)) {
            return Err(ClientError::CapabilityRequired);
        }
        Ok(())
    }
    /// Finish I/O permanently. Calling again resumes an interrupted close.
    /// # Errors
    /// Returns the carrier error without reopening application I/O.
    pub async fn shutdown(&mut self) -> Result<(), ShutdownError<C::Error>> {
        self.state = State::Closing;
        if let Some(carrier) = &mut self.carrier {
            carrier.shutdown().await.map_err(ShutdownError::Carrier)?;
        }
        self.carrier = None;
        self.state = State::Closed;
        Ok(())
    }
}
