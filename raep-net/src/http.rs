//! A single POST response slot, independent of the streaming GET.
//! Control success is 204, not a synthesized RAEP answer.
use crate::{map_codec, stream::Events, Endpoint, Error, Result};
use raep_transport::WebSocketCodec;
use raep_types::{
    Attachment, ConnectionId, Control, Domain, Envelope, Frame, ProtocolError, Response,
};
use reqwest::{header, Client, Method, RequestBuilder, StatusCode};
use std::marker::PhantomData;
use std::{future::Future, pin::Pin};

// The entire opening operation, including a possibly fragmented typed
// rejection, belongs to this attachment. Never start a second GET after
// selecting a command while waiting for headers or an error body.
enum Subscription<D: Domain> {
    Opening(Pin<Box<dyn Future<Output = Result<Events<D>>> + Send>>),
    Active(Box<Events<D>>),
}

pub(super) struct Http<D: Domain> {
    client: Client,
    endpoint: Endpoint,
    connection: Option<ConnectionId>,
    attachment: Option<Attachment>,
    pending: Option<Frame<D>>,
    events: Option<Subscription<D>>,
    replay_blocked: bool,
    _domain: PhantomData<fn() -> D>,
}

impl<D: Domain> Http<D> {
    pub(super) async fn open(endpoint: &Endpoint) -> Result<Self> {
        let client = Client::builder()
            .http1_only()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(endpoint.limits.connect_timeout)
            .build()
            .map_err(|_| Error::Configuration)?;
        let mut http = Self {
            client,
            endpoint: endpoint.clone(),
            connection: None,
            attachment: None,
            pending: None,
            events: None,
            replay_blocked: false,
            _domain: PhantomData,
        };
        let response = http
            .request(Method::GET, "/raep/v3/info")
            .send()
            .await
            .map_err(failure)?;
        http.pending = Some(json_frame(response, endpoint.limits.frame_bytes).await?);
        Ok(http)
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        let mut req = self
            .client
            .request(method, self.endpoint.url(path))
            .header(header::AUTHORIZATION, self.endpoint.auth.clone());
        if let Some(id) = &self.connection {
            req = req.header("x-raep-connection-id", id.as_str());
        }
        req
    }

    pub(super) async fn post(&mut self, frame: Frame<D>, text: String, limit: usize) -> Result<()> {
        if self.pending.is_some() {
            return Err(Error::Capacity);
        }
        let (Frame::Control(_) | Frame::Request(_)) = &frame else {
            return Err(Error::Protocol);
        };
        let negotiation = matches!(
            &frame,
            Frame::Control(Envelope {
                message: Control::Negotiate(_),
                ..
            })
        );
        if negotiation != self.connection.is_none() {
            return Err(Error::Protocol);
        }
        let no_answer = match &frame {
            Frame::Control(Envelope {
                message: Control::Replay(_),
                ..
            }) => {
                // Release the old GET before moving the server's cursor.
                // Never retry a conflict, or resume from a queued event id.
                self.events = None;
                self.replay_blocked = true;
                true
            }
            Frame::Control(Envelope {
                message: Control::Ack(_) | Control::Heartbeat(_),
                ..
            }) => true,
            _ => false,
        };
        let response = self
            .request(Method::POST, "/raep/v3/commands")
            .header(header::CONTENT_TYPE, "application/json")
            .body(text)
            .send()
            .await
            .map_err(failure)?;
        if response.status() == StatusCode::NO_CONTENT {
            if matches!(
                &frame,
                Frame::Control(Envelope {
                    message: Control::Replay(_),
                    ..
                })
            ) {
                self.replay_blocked = false;
            }
            return if no_answer {
                Ok(())
            } else {
                Err(Error::Protocol)
            };
        }
        let reply = json_frame(response, limit).await?;
        match &reply {
            Frame::Control(Envelope {
                message: Control::Welcome(welcome),
                ..
            }) if negotiation => {
                self.connection = Some(welcome.connection.clone());
            }
            Frame::Response(answer)
                if &answer.header.metadata.request == frame.id()
                    && (!no_answer || matches!(answer.message, Response::Rejected(_))) =>
            {
                match &answer.message {
                    Response::Attached(binding) => {
                        self.events = None;
                        self.replay_blocked = false;
                        self.attachment = Some(binding.clone());
                    }
                    Response::Detached(_) => {
                        self.events = None;
                        self.attachment = None;
                    }
                    _ => {}
                }
            }
            _ => return Err(Error::Protocol),
        }
        self.pending = Some(reply);
        Ok(())
    }

    /// A POST reply can complete while an earlier SSE read is still waiting.
    pub(super) fn interleaved_reply(&self) -> bool {
        self.pending.is_some() && self.events.is_some()
    }

    pub(super) async fn read(&mut self, limit: usize) -> Result<Frame<D>> {
        if let Some(frame) = self.pending.take() {
            return Ok(frame);
        }
        if self.replay_blocked {
            return Err(Error::Interrupted);
        }
        if self.events.is_none() {
            let binding = self.attachment.as_ref().ok_or(Error::Protocol)?;
            let session = binding.session.as_str();
            if matches!(session, "." | "..") {
                return Err(Error::Protocol);
            }
            let mut url = self.endpoint.url("/raep/v3/sessions");
            url.path_segments_mut()
                .map_err(|_| Error::Configuration)?
                .push(session)
                .push("events");
            let id = self.connection.as_ref().ok_or(Error::Protocol)?;
            let request = self
                .client
                .get(url)
                .header(header::AUTHORIZATION, self.endpoint.auth.clone())
                .header(header::ACCEPT, "text/event-stream")
                .header("x-raep-connection-id", id.as_str())
                .header("x-raep-attachment-id", binding.attachment.as_str());
            self.events = Some(Subscription::Opening(Box::pin(async move {
                let response = request.send().await.map_err(failure)?;
                if response.status() != StatusCode::OK {
                    return Err(rejection(response, limit).await);
                }
                if !media(&response, "text/event-stream") {
                    return Err(Error::Protocol);
                }
                Ok(Events::new(response, limit))
            })));
        }
        let events = self.events.as_mut().ok_or(Error::Interrupted)?;
        if let Subscription::Opening(open) = events {
            *events = Subscription::Active(Box::new(open.await?));
        }
        let Subscription::Active(stream) = events else {
            return Err(Error::Interrupted);
        };
        stream.next().await
    }

    pub(super) async fn release(&mut self) -> Result<()> {
        self.events = None;
        self.pending = None;
        if self.connection.is_some() {
            let response = self
                .request(Method::DELETE, "/raep/v3/connection")
                .send()
                .await
                .map_err(failure)?;
            if response.status() != StatusCode::NO_CONTENT {
                return Err(rejection(response, self.endpoint.limits.frame_bytes).await);
            }
            self.connection = None;
        }
        Ok(())
    }
}

fn media(response: &reqwest::Response, expected: &str) -> bool {
    let mut values = response.headers().get_all(header::CONTENT_TYPE).iter();
    values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|kind| kind.trim().eq_ignore_ascii_case(expected))
        && values.next().is_none()
}

async fn body(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|len| usize::try_from(len).map_or(true, |length| length > limit))
    {
        return Err(Error::Capacity);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(failure)? {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err(Error::Capacity);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn json_frame<D: Domain>(response: reqwest::Response, limit: usize) -> Result<Frame<D>> {
    let status = response.status();
    if !media(&response, "application/json") {
        return Err(Error::Status(status.as_u16()));
    }
    let bytes = body(response, limit).await?;
    match WebSocketCodec::new(limit).decode_text::<D>(&bytes) {
        Ok(frame) if status == StatusCode::OK => Ok(frame),
        Ok(
            frame @ Frame::Response(Envelope {
                message: Response::Rejected(_),
                ..
            }),
        ) if status.is_client_error() || status.is_server_error() => Ok(frame),
        Ok(_) => Err(Error::Protocol),
        Err(error) if status.is_success() => Err(map_codec(error)),
        Err(_) => Err(typed_error(&bytes, status)),
    }
}

fn typed_error(bytes: &[u8], status: StatusCode) -> Error {
    match serde_json::from_slice::<ProtocolError>(bytes) {
        Ok(error) => Error::Rejected(Box::new(error)),
        Err(_) => Error::Status(status.as_u16()),
    }
}

async fn rejection(response: reqwest::Response, limit: usize) -> Error {
    let status = response.status();
    if !media(&response, "application/json") {
        return Error::Status(status.as_u16());
    }
    match body(response, limit).await {
        Ok(bytes) => typed_error(&bytes, status),
        Err(error) => error,
    }
}

pub(super) fn failure(error: reqwest::Error) -> Error {
    if error.is_timeout() {
        Error::Deadline
    } else {
        Error::Network
    }
}
