#![warn(missing_docs)]

//! Carrier-independent client connection.
//!
//! A carrier moves text both ways; the client decides what the text means.
//! This keeps WebSocket and SSE on one implementation of handshake,
//! correlation and delivery instead of two.

use crate::{ClientError, Correlation, Delivery, StreamTracker};
use raep_types::{Envelope, FrameId, Hello, StandardFrameType, WIRE_VERSION};
use serde_json::Value;

/// One bidirectional carrier of RAEP envelopes.
pub trait Carrier {
    /// Carrier-specific failure.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Sends one envelope.
    ///
    /// # Errors
    ///
    /// Returns the carrier error when the peer is gone.
    fn send(&mut self, envelope: Envelope<Value>) -> Result<(), Self::Error>;

    /// Receives the next envelope, or `None` when the carrier closed.
    ///
    /// # Errors
    ///
    /// Returns the carrier error on a transport failure.
    fn recv(&mut self) -> Result<Option<Envelope<Value>>, Self::Error>;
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
    carrier: C,
    handshake: Handshake,
    correlation: Correlation,
    tracker: StreamTracker,
}

/// Errors raised by the client.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError<E: std::error::Error> {
    /// The carrier failed.
    #[error("carrier failed: {0}")]
    Carrier(#[from] E),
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
    pub fn connect(
        mut carrier: C,
        client_capabilities: &[String],
        dedup_capacity: usize,
    ) -> Result<Self, ConnectError<C::Error>> {
        let frame = carrier.recv()?.ok_or(ConnectError::MissingHello)?;
        let hello: Hello = match frame.kind {
            raep_types::FrameType::Standard(StandardFrameType::Hello) => {
                serde_json::from_value(frame.payload)
                    .map_err(|error| ConnectError::InvalidFrame(error.to_string()))?
            }
            raep_types::FrameType::Standard(StandardFrameType::Error) => {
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
        let negotiated: Vec<String> = hello
            .capabilities
            .iter()
            .filter(|capability| client_capabilities.contains(capability))
            .cloned()
            .collect();
        let correlation = Correlation::new(1024)
            .map_err(|_| ConnectError::InvalidFrame("capacity".to_owned()))?;
        let tracker = StreamTracker::new(0, dedup_capacity.max(1))
            .map_err(|_| ConnectError::InvalidFrame("capacity".to_owned()))?;
        Ok(Self {
            carrier,
            handshake: Handshake { hello, negotiated },
            correlation,
            tracker,
        })
    }

    /// Returns the negotiated handshake.
    pub fn handshake(&self) -> &Handshake {
        &self.handshake
    }

    /// Returns the last delivered sequence.
    pub fn cursor(&self) -> u64 {
        self.tracker.cursor()
    }

    /// Sends one request and tracks its id for correlation.
    ///
    /// # Errors
    ///
    /// Returns the carrier error when the send fails.
    pub fn send(&mut self, envelope: Envelope<Value>) -> Result<FrameId, C::Error> {
        let id = envelope.id.clone();
        self.correlation.track(id.clone());
        self.carrier.send(envelope)?;
        Ok(id)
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
    pub fn receive(&mut self) -> Result<Option<Processed>, NextError<C::Error>> {
        let frame = match self.carrier.recv() {
            Ok(Some(frame)) => frame,
            Ok(None) => return Ok(None),
            Err(error) => return Err(NextError::Carrier(error)),
        };
        let correlation = self
            .correlation
            .observe(frame.reference.as_ref(), || frame.id.clone());
        let delivery = self.tracker.accept(&frame).map_err(NextError::Client)?;
        Ok(Some(Processed {
            frame,
            correlation,
            delivery,
        }))
    }
}

/// Errors from [`Client::next`].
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
    pub correlation: crate::Correlated,
    /// Its delivery outcome.
    pub delivery: Delivery,
}
