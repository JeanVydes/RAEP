//! Handshake negotiation and its typed failures.
use super::Carrier;
use crate::ClientError;
use raep_types::*;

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
    /// The local or remote domain vocabulary identity is not compatible.
    #[error("domain vocabulary is not compatible")]
    DomainMismatch,
}

pub(crate) async fn negotiate<D: Domain, C: Carrier<D>>(
    carrier: &mut C,
    offer: &Negotiate,
) -> Result<Handshake, ConnectError<C::Error>> {
    let local = D::identity().map_err(|_| ConnectError::DomainMismatch)?;
    if offer.domain != local {
        return Err(ConnectError::DomainMismatch);
    }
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
    if hello.domain != local {
        return Err(ConnectError::DomainMismatch);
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
    if welcome.domain != hello.domain {
        return Err(ConnectError::Negotiation);
    }
    let selected = &welcome.capabilities;
    if selected.negotiate(selected, &hello.capabilities) != *selected
        || selected.negotiate(selected, &offer.capabilities) != *selected
    {
        return Err(ConnectError::Negotiation);
    }
    Ok(Handshake { hello, welcome })
}

fn timestamp() -> Result<i64, ClientError> {
    #[cfg(not(target_arch = "wasm32"))]
    use std::time::{SystemTime, UNIX_EPOCH};
    #[cfg(target_arch = "wasm32")]
    use web_time::{SystemTime, UNIX_EPOCH};

    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ClientError::Protocol)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| ClientError::Protocol)
}
