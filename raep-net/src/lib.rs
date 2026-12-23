#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

mod endpoint;
mod http;
mod stream;
mod websocket;

pub use endpoint::{Endpoint, Limits};
use raep_client::Carrier;
use raep_transport::WebSocketCodec;
use raep_types::{Control, Domain, Envelope, Frame, ProtocolError};
use std::{fmt, time::Duration};

/// Transport failure with no URL, credential, payload or underlying I/O text.
#[derive(thiserror::Error)]
pub enum NetworkError {
    /// Origin, bearer, limits or target are invalid.
    #[error("invalid RAEP endpoint or limits")]
    Configuration,
    /// Network, TLS or WebSocket handshake error.
    #[error("network operation failed")]
    Network,
    /// A complete frame or operation did not arrive within the deadline.
    #[error("RAEP I/O deadline elapsed")]
    Deadline,
    /// Binding format, subprotocol or direction mismatch.
    #[error("invalid RAEP carrier data")]
    Protocol,
    /// The configured or advertised wire limit would be exceeded.
    #[error("RAEP carrier limit exceeded")]
    Capacity,
    /// HTTP status without a valid RAEP frame or typed error.
    #[error("unexpected HTTP status {0}")]
    Status(u16),
    /// A typed HTTP failure outside a correlated command reply.
    #[error("HTTP binding rejected the operation")]
    Rejected(Box<ProtocolError>),
    /// SSE ended or an abnormal WebSocket close was received.
    #[error("delivery interrupted; reconnect from the confirmed position")]
    Interrupted,
    /// Interrupted I/O invalidated this generation, or shutdown started.
    #[error("carrier is no longer usable")]
    Closed,
}
impl fmt::Debug for NetworkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
type Error = NetworkError;
type Result<T> = std::result::Result<T, Error>;

enum Binding<D: Domain> {
    Socket(Box<websocket::Socket>),
    Http(Box<http::Http<D>>),
}

/// One bounded reader and writer. Dropping a pending read preserves the
/// parser, in-flight subscription and deadline until a frame completes.
/// Cancelling a write or reaching an I/O deadline invalidates the carrier:
/// an effect may already have reached the peer. Never retry it implicitly.
pub struct NetworkCarrier<D: Domain> {
    binding: Option<Binding<D>>,
    usable: bool,
    frame_bytes: usize,
    deadline: Duration,
    read_until: Option<tokio::time::Instant>,
}

impl<D: Domain> NetworkCarrier<D> {
    fn new(binding: Binding<D>, limits: Limits) -> Self {
        Self {
            binding: Some(binding),
            usable: true,
            frame_bytes: limits.frame_bytes,
            deadline: limits.io_timeout,
            read_until: None,
        }
    }
    fn begin(&mut self) -> Result<&mut Binding<D>> {
        if !std::mem::take(&mut self.usable) {
            return Err(Error::Closed);
        }
        // Local input may have won selection and taken longer than the
        // original read budget. Never start another effect in that gap.
        if self
            .read_until
            .is_some_and(|until| tokio::time::Instant::now() >= until)
        {
            return Err(Error::Deadline);
        }
        self.binding.as_mut().ok_or(Error::Closed)
    }
}

impl<D: Domain> raep_client::CancelSafeRead<D> for NetworkCarrier<D> {}

impl<D: Domain> Carrier<D> for NetworkCarrier<D> {
    type Error = NetworkError;

    async fn send(&mut self, frame: Frame<D>) -> Result<()> {
        let deadline = self.deadline;
        let limit = self.frame_bytes;
        let binding = self.begin()?;
        let wire = WebSocketCodec::new(limit)
            .encode(&frame)
            .map_err(map_codec)?;
        tokio::time::timeout(deadline, async {
            match binding {
                Binding::Socket(socket) => socket.send(wire).await,
                Binding::Http(http) => http.post(frame, wire, limit).await,
            }
        })
        .await
        .map_err(|_| Error::Deadline)??;
        self.usable = true;
        Ok(())
    }

    async fn recv(&mut self) -> Result<Option<Frame<D>>> {
        if !self.usable {
            return Err(Error::Closed);
        }
        let binding = self.binding.as_mut().ok_or(Error::Closed)?;
        let limit = self.frame_bytes;
        let now = tokio::time::Instant::now();
        let deadline = now.checked_add(self.deadline).ok_or(Error::Configuration)?;
        let until = *self.read_until.get_or_insert(deadline);
        // timeout_at polls ready work first. Do not grant an expired read
        // another ready poll merely because a select branch interrupted it.
        if now >= until {
            self.usable = false;
            return Err(Error::Deadline);
        }
        let interleaved = matches!(binding, Binding::Http(http) if http.interleaved_reply());
        let result = tokio::time::timeout_at(until, async {
            match binding {
                Binding::Socket(socket) => socket.read::<D>(limit).await,
                Binding::Http(http) => http.read(limit).await.map(Some),
            }
        })
        .await;
        self.usable = false;
        if !interleaved {
            self.read_until = None;
        }
        let received = result.map_err(|_| Error::Deadline)??;
        if let Some(Frame::Control(Envelope {
            message: Control::Hello(hello),
            ..
        })) = &received
        {
            self.frame_bytes = self
                .frame_bytes
                .min(usize::try_from(hello.limits.max_frame_bytes).unwrap_or(usize::MAX));
        }
        self.usable = received.is_some();
        Ok(received)
    }

    async fn shutdown(&mut self) -> Result<()> {
        self.usable = false;
        if let Some(mut binding) = self.binding.take() {
            tokio::time::timeout(self.deadline, async {
                match &mut binding {
                    Binding::Socket(socket) => socket.close().await,
                    Binding::Http(http) => http.release().await,
                }
            })
            .await
            .map_err(|_| Error::Deadline)??;
        }
        Ok(())
    }
}

fn map_codec(error: raep_transport::WebSocketError) -> Error {
    match error {
        raep_transport::WebSocketError::FrameTooLarge { .. } => Error::Capacity,
        raep_transport::WebSocketError::BinaryFrame
        | raep_transport::WebSocketError::InvalidJson(_) => Error::Protocol,
    }
}
