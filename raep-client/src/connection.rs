#![warn(missing_docs)]

//! Carrier-independent client connection.
//!
//! A carrier moves envelopes both ways; the client decides what they mean.
//! This keeps WebSocket and SSE on one implementation of handshake,
//! correlation and delivery instead of two.
//!
//! Everything here is `async` but runtime-free: the carrier returns
//! `impl Future + Send` (RPITIT), so the client names no executor and depends
//! on none. A native executor and a browser's own scheduler can both drive it.

use crate::{ClientError, Correlated, Correlation, Delivery, ResumeRequest, StreamTracker};
use raep_types::{
    Ack, CancelTurn, Envelope, FrameId, FrameType, Hello, SessionAttach, SessionId,
    StandardFrameType, TurnId, WIRE_VERSION,
};
use serde_json::Value;
use std::future::Future;

/// One bidirectional carrier of RAEP envelopes.
///
/// The returned futures are `Send`, so a multi-threaded executor can drive the
/// client. The trait names no executor and requires none.
pub trait Carrier {
    /// Carrier-specific failure.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Sends one envelope.
    ///
    /// # Errors
    ///
    /// Returns the carrier error when the peer is gone.
    fn send<'a>(
        &'a mut self,
        envelope: Envelope<Value>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a;

    /// Receives the next envelope, or `None` when the carrier closed.
    ///
    /// # Errors
    ///
    /// Returns the carrier error on a transport failure.
    fn recv(&mut self)
        -> impl Future<Output = Result<Option<Envelope<Value>>, Self::Error>> + Send;

    /// Closes this carrier during client shutdown or replacement.
    ///
    /// Carriers that need no explicit close may keep the default. The method
    /// is safe to call more than once after an interrupted shutdown.
    fn shutdown(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async { Ok(()) }
    }
}

/// What the handshake established.
#[derive(Clone, Debug, PartialEq)]
pub struct Handshake {
    /// The server's hello.
    pub hello: Hello,
    /// Capabilities both sides understand.
    pub negotiated: Vec<String>,
}

impl Handshake {
    /// Returns whether a capability was negotiated.
    pub fn has(&self, capability: &str) -> bool {
        self.negotiated.iter().any(|name| name == capability)
    }
}

/// A connected RAEP client over any carrier.
#[derive(Debug)]
pub struct Client<C> {
    carrier: Option<C>,
    handshake: Handshake,
    correlation: Correlation,
    tracker: StreamTracker,
    correlation_capacity: usize,
    dedup_capacity: usize,
    client_capabilities: Vec<String>,
    last_ack_sent: u64,
    unresolved_requests: Vec<FrameId>,
    state: ConnectionState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ConnectionState {
    Open,
    Reconnecting,
    Disconnected,
    ShuttingDown,
    Closed,
}

/// Errors raised by the client.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError<E: std::error::Error> {
    /// The carrier failed.
    #[error("carrier failed: {0}")]
    Carrier(E),
    /// The server did not start with HELLO.
    #[error("the server did not send HELLO first")]
    MissingHello,
    /// No wire version is shared.
    #[error("no shared wire version: server offers {offered:?}")]
    VersionMismatch {
        /// Versions the server offered.
        offered: Vec<String>,
    },
    /// A protocol frame was malformed.
    #[error("malformed frame: {0}")]
    InvalidFrame(String),
    /// A client-side bound is invalid.
    #[error(transparent)]
    Client(#[from] ClientError),
}

impl<C: Carrier> Client<C> {
    /// Performs the handshake over an open carrier.
    ///
    /// The client's own capability list is intersected with the server's.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectError`] when the carrier fails or the handshake is
    /// invalid.
    pub async fn connect(
        mut carrier: C,
        client_capabilities: &[String],
        dedup_capacity: usize,
    ) -> Result<Self, ConnectError<C::Error>> {
        let handshake = read_handshake(&mut carrier, client_capabilities).await?;
        let correlation = Correlation::new(1024).map_err(ConnectError::Client)?;
        let tracker = StreamTracker::new(0, dedup_capacity)?;
        Ok(Self {
            carrier: Some(carrier),
            handshake,
            correlation,
            tracker,
            correlation_capacity: 1024,
            dedup_capacity,
            client_capabilities: client_capabilities.to_vec(),
            last_ack_sent: 0,
            unresolved_requests: Vec::new(),
            state: ConnectionState::Open,
        })
    }

    /// Returns the negotiated handshake.
    pub fn handshake(&self) -> &Handshake {
        &self.handshake
    }

    /// Returns the last application-confirmed sequence. This is the safe
    /// cursor for resume and acknowledgement.
    pub fn cursor(&self) -> u64 {
        self.tracker.cursor()
    }

    /// Returns the last contiguous sequence received from the carrier,
    /// whether or not the application has applied it.
    pub fn received_cursor(&self) -> u64 {
        self.tracker.received_cursor()
    }

    /// Returns the last contiguous sequence applied by the application.
    pub fn confirmed_cursor(&self) -> u64 {
        self.tracker.confirmed_cursor()
    }

    /// Returns the reconnect request derived from the confirmed cursor.
    pub fn resume_request(&self) -> ResumeRequest {
        self.tracker.resume_request()
    }

    /// Returns the current stream generation.
    pub fn generation(&self) -> u64 {
        self.tracker.generation()
    }

    /// Sends one request and tracks its id for correlation.
    ///
    /// The correlation slot is reserved before the frame leaves, so a sent
    /// frame is always correlatable, and the reservation is released when the
    /// carrier refuses the frame or the future is cancelled mid-send. A failed
    /// or cancelled send therefore leaves no pending request.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::Client`] when correlation is full (nothing is
    /// sent), or [`SendError::Carrier`] when the send fails.
    pub async fn send(
        &mut self,
        envelope: Envelope<Value>,
    ) -> Result<FrameId, SendError<C::Error>> {
        if self.state != ConnectionState::Open {
            return Err(SendError::Client(self.connection_error()));
        }
        if envelope.kind == FrameType::Standard(StandardFrameType::Ack) {
            let requested = envelope
                .payload
                .get("last_seq")
                .and_then(Value::as_u64)
                .ok_or_else(|| SendError::Client(ClientError::InvalidAcknowledgement))?;
            if envelope
                .payload
                .get("consumer_id")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            {
                return Err(SendError::Client(ClientError::InvalidAcknowledgement));
            }
            let confirmed = self.tracker.confirmed_cursor();
            if requested > confirmed {
                return Err(SendError::Client(ClientError::AcknowledgementAhead {
                    requested,
                    confirmed,
                }));
            }
        }
        let id = envelope.id.clone();
        self.correlation
            .track(id.clone())
            .map_err(SendError::Client)?;
        let mut reservation = Reservation {
            correlation: &mut self.correlation,
            id: id.clone(),
            committed: false,
        };
        let mut attempt = ConnectionAttempt::new(&mut self.state);
        let result = match self.carrier.as_mut() {
            Some(carrier) => carrier.send(envelope).await,
            None => return Err(SendError::Client(ClientError::NotConnected)),
        };
        match result {
            Ok(()) => {
                reservation.committed = true;
                attempt.commit();
                Ok(id)
            }
            Err(error) => {
                drop(attempt);
                drop(reservation);
                self.carrier = None;
                Err(SendError::Carrier(error))
            }
        }
    }

    /// Returns the number of pending (unanswered) requests.
    pub fn pending(&self) -> usize {
        self.correlation.len()
    }

    /// Releases a pending request without an answer.
    ///
    /// Returns whether it was pending. Use it after cancelling or timing out a
    /// request so its slot is reusable.
    pub fn forget(&mut self, id: &FrameId) -> bool {
        self.correlation.forget(id)
    }

    /// Returns requests whose answers were pending when the previous carrier
    /// was replaced. Their outcomes are unknown; reconcile them by their
    /// original frame or operation identities instead of inventing new IDs.
    pub fn take_unresolved_requests(&mut self) -> Vec<FrameId> {
        std::mem::take(&mut self.unresolved_requests)
    }

    /// Marks one delivered sequence as applied by the application.
    pub fn confirm(&mut self, sequence: u64) -> Result<(), ClientError> {
        self.tracker.confirm(sequence)
    }

    /// Confirms one processed sequenced event. Unsequenced control frames,
    /// duplicates and gaps cannot advance the application cursor.
    pub fn confirm_processed(&mut self, processed: &Processed) -> Result<(), ClientError> {
        match processed.delivery {
            Delivery::Deliver { sequence } => self.confirm(sequence),
            _ => Err(ClientError::NotPendingConfirmation),
        }
    }

    /// Sends an ACK for the application-confirmed cursor, never the merely
    /// received cursor. `attachment_id` is the stable identity returned by
    /// `SESSION_ATTACH` and remains the same across ACK frames. Returns `None`
    /// when nothing new is confirmed.
    pub async fn acknowledge_confirmed(
        &mut self,
        session_id: &SessionId,
        attachment_id: &str,
        timestamp: i64,
    ) -> Result<Option<FrameId>, SendError<C::Error>> {
        let cursor = self.tracker.confirmed_cursor();
        if cursor == 0 || cursor <= self.last_ack_sent {
            return Ok(None);
        }
        let mut payload = serde_json::to_value(Ack { last_seq: cursor })
            .map_err(|error| SendError::Client(ClientError::Serialization(error.to_string())))?;
        payload["consumer_id"] = Value::String(attachment_id.to_owned());
        let mut frame = Envelope::new(
            FrameType::Standard(StandardFrameType::Ack),
            payload,
            timestamp,
        );
        frame.session_id = session_id.as_str().to_owned();
        let id = self.send(frame).await?;
        self.last_ack_sent = cursor;
        Ok(Some(id))
    }

    /// Rebuilds local delivery state after the application has applied a
    /// complete authoritative snapshot at `sequence`.
    pub fn rebuild_at(&mut self, sequence: u64) -> Result<(), ClientError> {
        self.tracker.rebuild_at(sequence)
    }

    /// Sends a cancellation for the exact opaque turn identifier supplied by
    /// the caller. RAEP does not derive turn identity from execution identity.
    pub async fn cancel_turn(
        &mut self,
        session_id: &SessionId,
        turn_id: TurnId,
        request: CancelTurn,
        timestamp: i64,
    ) -> Result<FrameId, SendError<C::Error>> {
        let payload = serde_json::to_value(request)
            .map_err(|error| SendError::Client(ClientError::Serialization(error.to_string())))?;
        let mut frame = Envelope::new(
            FrameType::Standard(StandardFrameType::CancelTurn),
            payload,
            timestamp,
        );
        frame.session_id = session_id.as_str().to_owned();
        frame.turn_id = Some(turn_id);
        self.send(frame).await
    }

    /// Processes one inbound frame.
    ///
    /// Returns `None` when the carrier closed. It is deliberately not called
    /// `next`: it is not an `Iterator` (it borrows the carrier and can fail),
    /// so it does not pretend to be one.
    ///
    /// # Errors
    ///
    /// Returns the carrier failure, or [`ClientError`] from delivery.
    pub async fn receive(&mut self) -> Result<Option<Processed>, NextError<C::Error>> {
        if self.state != ConnectionState::Open {
            return Err(NextError::Client(self.connection_error()));
        };
        if self.tracker.pending_confirmations() >= self.dedup_capacity {
            return Err(NextError::Client(ClientError::ConfirmationBackpressure));
        }
        let mut attempt = ConnectionAttempt::new(&mut self.state);
        let received = match self.carrier.as_mut() {
            Some(carrier) => carrier.recv().await,
            None => return Err(NextError::Client(ClientError::NotConnected)),
        };
        let frame = match received {
            Ok(Some(frame)) => {
                attempt.commit();
                frame
            }
            Ok(None) => {
                attempt.disconnect();
                self.carrier = None;
                return Ok(None);
            }
            Err(error) => {
                attempt.disconnect();
                self.carrier = None;
                return Err(NextError::Carrier(error));
            }
        };
        let generation = self.tracker.generation();
        let correlation = if is_terminal_response(&frame.kind) {
            self.correlation
                .observe(frame.reference.as_ref(), || frame.id.clone())
        } else {
            self.correlation
                .observe_event(frame.reference.as_ref(), || frame.id.clone())
        };
        let replay_expired = matches!(&frame.kind, FrameType::Standard(StandardFrameType::Error))
            && frame.payload.get("code").and_then(Value::as_str) == Some("REPLAY_UNAVAILABLE");
        let delivery = if replay_expired {
            self.tracker.mark_discontinuity();
            Delivery::ReplayExpired {
                resume_from: self.tracker.confirmed_cursor(),
            }
        } else {
            self.tracker
                .accept(&frame, generation)
                .map_err(NextError::Client)?
        };
        Ok(Some(Processed {
            frame,
            correlation,
            delivery,
        }))
    }

    fn connection_error(&self) -> ClientError {
        if self.state == ConnectionState::Closed {
            ClientError::Shutdown
        } else {
            ClientError::NotConnected
        }
    }

    /// Replaces a failed carrier, repeats HELLO negotiation, and sends a
    /// typed `SESSION_ATTACH` with `resume_from_seq` set to the last
    /// application-confirmed event. The returned frame id is the new
    /// attachment identity to use for attachment-scoped acknowledgements.
    /// Pending request correlations are surfaced
    /// through [`Self::take_unresolved_requests`]; this method never retries
    /// their effects with new identifiers.
    pub async fn reconnect(
        &mut self,
        mut carrier: C,
        session_id: &SessionId,
        mut attach: SessionAttach,
        timestamp: i64,
    ) -> Result<FrameId, ReconnectError<C::Error>> {
        if self.state == ConnectionState::Closed {
            return Err(ReconnectError::Client(ClientError::Shutdown));
        }
        self.state = ConnectionState::Reconnecting;
        if let Some(previous) = self.carrier.as_mut() {
            if let Err(error) = previous.shutdown().await {
                self.state = ConnectionState::Disconnected;
                return Err(ReconnectError::PreviousCarrier(error));
            }
        }
        self.carrier = None;
        let handshake = match read_handshake(&mut carrier, &self.client_capabilities).await {
            Ok(handshake) => handshake,
            Err(error) => {
                self.state = ConnectionState::Disconnected;
                return Err(ReconnectError::Connect(error));
            }
        };
        let mut tracker = self.tracker.clone();
        if let Err(error) = tracker.replace_stream() {
            self.state = ConnectionState::Disconnected;
            return Err(ReconnectError::Client(error));
        }
        let resume_from = tracker.confirmed_cursor();
        attach.resume_from_seq = Some(resume_from);
        let payload = match serde_json::to_value(attach) {
            Ok(payload) => payload,
            Err(error) => {
                self.state = ConnectionState::Disconnected;
                return Err(ReconnectError::Client(ClientError::Serialization(
                    error.to_string(),
                )));
            }
        };
        let mut frame = Envelope::new(
            FrameType::Standard(StandardFrameType::SessionAttach),
            payload,
            timestamp,
        );
        frame.session_id = session_id.as_str().to_owned();

        self.unresolved_requests.extend(self.correlation.drain());
        self.correlation =
            Correlation::new(self.correlation_capacity).map_err(ReconnectError::Client)?;
        self.tracker = tracker;
        // The new attachment has its own consumer identity. Re-ack the
        // confirmed cursor on that attachment instead of assuming its server
        // side consumer already inherited the previous attachment's state.
        self.last_ack_sent = 0;
        self.handshake = handshake;
        self.carrier = Some(carrier);
        self.state = ConnectionState::Open;
        self.send(frame).await.map_err(ReconnectError::Send)
    }

    /// Shuts down the active carrier. A canceled or failed close may be
    /// retried; once it succeeds, sends and receives remain closed.
    pub async fn shutdown(&mut self) -> Result<(), ShutdownError<C::Error>> {
        if self.state == ConnectionState::Closed {
            return Ok(());
        }
        self.state = ConnectionState::ShuttingDown;
        match self.carrier.as_mut() {
            Some(carrier) => match carrier.shutdown().await {
                Ok(()) => {
                    self.carrier = None;
                    self.state = ConnectionState::Closed;
                    Ok(())
                }
                Err(error) => Err(ShutdownError::Carrier(error)),
            },
            None => {
                self.state = ConnectionState::Closed;
                Ok(())
            }
        }
    }

    /// Returns whether the connection has completed shutdown and can no
    /// longer be reconnected.
    pub fn is_shutdown(&self) -> bool {
        self.state == ConnectionState::Closed
    }
}

fn is_terminal_response(kind: &FrameType) -> bool {
    matches!(
        kind,
        FrameType::Standard(
            StandardFrameType::Error
                | StandardFrameType::SessionAttached
                | StandardFrameType::SessionClosed
                | StandardFrameType::SessionState
                | StandardFrameType::OperationResult
                | StandardFrameType::HistoryPage
                | StandardFrameType::JobListResult
                | StandardFrameType::JobState
                | StandardFrameType::JobFinished
                | StandardFrameType::ImportResult
        )
    )
}

/// Failure while replacing a connection and resuming a session.
#[derive(Debug, thiserror::Error)]
pub enum ReconnectError<E: std::error::Error> {
    /// The new carrier failed handshake negotiation.
    #[error(transparent)]
    Connect(#[from] ConnectError<E>),
    /// Client recovery state could not be advanced safely.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// The resume attachment could not be sent.
    #[error(transparent)]
    Send(#[from] SendError<E>),
    /// The old carrier could not be closed; it remains available for a retry.
    #[error("previous carrier shutdown failed: {0}")]
    PreviousCarrier(E),
}

/// Failure while closing a carrier.
#[derive(Debug, thiserror::Error)]
pub enum ShutdownError<E: std::error::Error> {
    /// The carrier did not complete shutdown; calling shutdown again is safe.
    #[error("carrier shutdown failed: {0}")]
    Carrier(E),
}

/// Makes a canceled send or receive unusable until reconnect. The carrier
/// remains owned by the client so reconnect can close it if possible.
struct ConnectionAttempt<'a> {
    state: &'a mut ConnectionState,
    committed: bool,
}

impl<'a> ConnectionAttempt<'a> {
    fn new(state: &'a mut ConnectionState) -> Self {
        Self {
            state,
            committed: false,
        }
    }

    fn commit(&mut self) {
        self.committed = true;
        *self.state = ConnectionState::Open;
    }

    fn disconnect(&mut self) {
        self.committed = true;
        *self.state = ConnectionState::Disconnected;
    }
}

impl Drop for ConnectionAttempt<'_> {
    fn drop(&mut self) {
        if !self.committed {
            *self.state = ConnectionState::Disconnected;
        }
    }
}

async fn read_handshake<C: Carrier>(
    carrier: &mut C,
    client_capabilities: &[String],
) -> Result<Handshake, ConnectError<C::Error>> {
    let frame = carrier
        .recv()
        .await
        .map_err(ConnectError::Carrier)?
        .ok_or(ConnectError::MissingHello)?;
    let hello: Hello = match frame.kind {
        FrameType::Standard(StandardFrameType::Hello) => serde_json::from_value(frame.payload)
            .map_err(|error| ConnectError::InvalidFrame(error.to_string()))?,
        FrameType::Standard(StandardFrameType::Error) => {
            return Err(ConnectError::InvalidFrame(frame.payload.to_string()));
        }
        _ => return Err(ConnectError::MissingHello),
    };
    if !hello
        .wire_versions
        .iter()
        .any(|version| version == WIRE_VERSION)
    {
        return Err(ConnectError::VersionMismatch {
            offered: hello.wire_versions,
        });
    }
    let negotiated = hello
        .capabilities
        .iter()
        .filter(|capability| client_capabilities.contains(capability))
        .cloned()
        .collect();
    Ok(Handshake { hello, negotiated })
}

/// Errors from [`Client::send`].
#[derive(Debug, thiserror::Error)]
pub enum SendError<E: std::error::Error> {
    /// The carrier failed.
    #[error("carrier failed: {0}")]
    Carrier(E),
    /// Correlation bookkeeping failed.
    #[error(transparent)]
    Client(#[from] ClientError),
}

/// A tracked request whose send has not succeeded yet.
///
/// Dropping it before it is committed (carrier failure or cancellation of the
/// send future) releases the correlation slot.
struct Reservation<'a> {
    correlation: &'a mut Correlation,
    id: FrameId,
    committed: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.correlation.forget(&self.id);
        }
    }
}

/// Errors from [`Client::receive`].
#[derive(Debug, thiserror::Error)]
pub enum NextError<E: std::error::Error> {
    /// The carrier failed.
    #[error("carrier failed: {0}")]
    Carrier(E),
    /// Delivery handling failed.
    #[error(transparent)]
    Client(#[from] ClientError),
}

/// One inbound frame with everything the client decided about it.
#[derive(Debug)]
pub struct Processed {
    /// The frame itself.
    pub frame: Envelope<Value>,
    /// Its correlation outcome.
    pub correlation: Correlated,
    /// Its delivery outcome.
    pub delivery: Delivery,
}
