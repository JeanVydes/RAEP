//! One WS reader; no detached pumping tasks and no write retry.
use super::{map_codec, Endpoint, Error, Result};
use futures_util::{SinkExt, StreamExt};
use raep_transport::WebSocketCodec;
use raep_types::{Domain, Frame};
use reqwest::header::{AUTHORIZATION, SEC_WEBSOCKET_PROTOCOL};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{
        client::IntoClientRequest, protocol::WebSocketConfig, Error as WsError, Message,
    },
    MaybeTlsStream, WebSocketStream,
};

const PROTOCOL: &str = "raep.v3";
enum Flush {
    Pong,
    Close { normal: bool },
}

pub(super) struct Socket {
    io: WebSocketStream<MaybeTlsStream<TcpStream>>,
    pending: Option<Flush>,
}

impl Socket {
    pub(super) async fn open(endpoint: &Endpoint) -> Result<Self> {
        let mut url = endpoint.url("/raep/v3/ws");
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        url.set_scheme(scheme).map_err(|_| Error::Configuration)?;
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|_| Error::Configuration)?;
        request
            .headers_mut()
            .insert(AUTHORIZATION, endpoint.auth.clone());
        request.headers_mut().insert(
            SEC_WEBSOCKET_PROTOCOL,
            reqwest::header::HeaderValue::from_static(PROTOCOL),
        );
        let limit = endpoint.limits.frame_bytes;
        let config = WebSocketConfig::default()
            .write_buffer_size(0)
            .max_write_buffer_size(limit.saturating_add(1024))
            .max_frame_size(Some(limit))
            .max_message_size(Some(limit));
        let (socket, response) = connect_async_with_config(request, Some(config), true)
            .await
            .map_err(failure)?;
        let mut protocols = response.headers().get_all(SEC_WEBSOCKET_PROTOCOL).iter();
        if protocols.next().and_then(|v| v.to_str().ok()) != Some(PROTOCOL)
            || protocols.next().is_some()
        {
            return Err(Error::Protocol);
        }
        Ok(Self {
            io: socket,
            pending: None,
        })
    }

    pub(super) async fn send(&mut self, text: String) -> Result<()> {
        if matches!(self.pending, Some(Flush::Close { .. })) {
            return Err(Error::Interrupted);
        }
        self.io
            .send(Message::Text(text.into()))
            .await
            .map_err(failure)
    }

    pub(super) async fn read<D: Domain>(&mut self, limit: usize) -> Result<Option<Frame<D>>> {
        loop {
            // Tungstenite owns fragmented messages and auto-replies. Record
            // the required flush before yielding; resume it before next().
            if let Some(pending) = &self.pending {
                let result = self.io.flush().await;
                if let Flush::Close { normal } = pending {
                    match result {
                        Ok(()) | Err(WsError::AlreadyClosed | WsError::ConnectionClosed) => {}
                        Err(error) => return Err(failure(error)),
                    }
                    return if *normal {
                        Ok(None)
                    } else {
                        Err(Error::Interrupted)
                    };
                }
                result.map_err(failure)?;
                self.pending = None;
            }
            let item = self.io.next().await.ok_or(Error::Interrupted)?;
            match item.map_err(failure)? {
                Message::Text(text) => {
                    return WebSocketCodec::new(limit)
                        .decode_text::<D>(text.as_bytes())
                        .map(Some)
                        .map_err(map_codec)
                }
                Message::Ping(_) => self.pending = Some(Flush::Pong),
                Message::Pong(_) => {}
                Message::Close(close) => {
                    self.pending = Some(Flush::Close {
                        normal: close.is_none_or(|f| u16::from(f.code) == 1000),
                    });
                }
                Message::Frame(_) | Message::Binary(_) => return Err(Error::Protocol),
            }
        }
    }

    pub(super) async fn close(&mut self) -> Result<()> {
        if matches!(self.pending, Some(Flush::Close { .. })) {
            return match self.io.flush().await {
                Ok(()) | Err(WsError::AlreadyClosed | WsError::ConnectionClosed) => Ok(()),
                Err(error) => Err(failure(error)),
            };
        }
        match self.io.close(None).await {
            Err(WsError::AlreadyClosed | WsError::ConnectionClosed) => return Ok(()),
            Err(error) => return Err(failure(error)),
            Ok(()) => {}
        }
        // The peer releases authority before acknowledging close. Do not
        // consume the discarded suffix as application progress.
        while let Some(item) = self.io.next().await {
            match item {
                Ok(Message::Close(_)) | Err(WsError::ConnectionClosed | WsError::AlreadyClosed) => {
                    break
                }
                Ok(_) => continue,
                Err(error) => return Err(failure(error)),
            }
        }
        Ok(())
    }
}

fn failure(error: WsError) -> Error {
    match error {
        WsError::Capacity(_) | WsError::WriteBufferFull(_) => Error::Capacity,
        WsError::Http(reply) => Error::Status(reply.status().as_u16()),
        WsError::Protocol(_) | WsError::Utf8(_) => Error::Protocol,
        WsError::ConnectionClosed | WsError::AlreadyClosed => Error::Interrupted,
        _ => Error::Network,
    }
}
