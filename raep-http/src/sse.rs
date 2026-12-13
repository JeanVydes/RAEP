//! SSE observes an existing, authenticated binding. Reading a URL never
//! acquires authority. A numeric SSE id is resolved only inside that stream.
use crate::{
    commands::error,
    state::{failure, header, now, Reader, Shared},
};
use axum::{
    extract::{Path, State},
    http::{header::CACHE_CONTROL, HeaderMap},
    response::{
        sse::{Event, KeepAlive},
        IntoResponse, Response, Sse,
    },
};
use raep_ports::{Authenticator, Authorizer};
use raep_server::ConnectionContext;
use raep_types::{
    AttachmentId, Control, Envelope, FrameId, ProtocolError, Replay, Sequence,
    StandardErrorCode as Code, StreamPosition,
};
use std::{convert::Infallible, time::Duration};

struct Subscription<A, U> {
    state: Shared<A, U>,
    connection: ConnectionContext,
    reader: Reader<A, U>,
    credential_expiry: Option<i64>,
}

impl<A: Authorizer + Sync, U> Subscription<A, U> {
    async fn next(&self) -> Option<Event> {
        let id = &self.reader.id;
        let server = &self.state.server;
        // Pull one at the consumer's pace: each item is reauthorized after any
        // previous network stall. No queue of stale authorized projections.
        let pull = server.next_events(&self.connection, id, &self.state.authorizer, 1);
        // The request credential can be shorter lived than the negotiated
        // connection. An idle keepalive must not retain its exclusive reader.
        let batch = if let Some(expiry) = self.credential_expiry {
            let remaining = u64::try_from(expiry.checked_sub(now())?).ok()?;
            tokio::time::timeout(Duration::from_millis(remaining), pull)
                .await
                .ok()?
        } else {
            pull.await
        };
        let event = batch.ok()?.into_iter().next()?;
        let fields = self.state.sse.event(&event).ok()?;
        let output = Event::default()
            .event(fields.event)
            .id(fields.id?.to_string())
            .data(fields.data);
        if self
            .credential_expiry
            .is_some_and(|expires| expires <= now())
        {
            return None;
        }
        // Axum's response body is the final observable handoff on this binding;
        // it does not prove receipt or processing at the peer.
        server
            .record_emitted(&self.connection, id, &event.header.metadata.position)
            .ok()?;
        Some(output)
    }
}

async fn subscribe<A: Authorizer + Sync, U: Authenticator>(
    state: Shared<A, U>,
    session: &str,
    headers: &HeaderMap,
) -> Result<Subscription<A, U>, ProtocolError> {
    let identity = state.authenticate(headers).await?;
    let connection = state.connection(&identity, headers)?;
    let raw = header(headers, "x-raep-attachment-id")?
        .ok_or_else(|| failure(Code::MalformedRequest, "attachment required"))?;
    let id = AttachmentId::new(raw)
        .map_err(|_| failure(Code::MalformedRequest, "invalid attachment"))?;
    let binding = state.server.attachment(&connection, &id)?;
    if binding.session.as_str() != session {
        return Err(failure(
            Code::Forbidden,
            "attachment does not belong to this session",
        ));
    }
    let reader = Reader::claim(&state, id)?;
    if let Some(raw) = header(headers, "last-event-id")? {
        let sequence = raw
            .parse::<Sequence>()
            .map_err(|_| failure(Code::MalformedRequest, "invalid Last-Event-ID"))?;
        if raw != sequence.to_string() {
            return Err(failure(
                Code::MalformedRequest,
                "noncanonical Last-Event-ID",
            ));
        }
        let after = Some(StreamPosition {
            stream: binding.stream,
            sequence,
        });
        let control = Envelope::new(
            FrameId::generate(),
            now(),
            (),
            Control::Replay(Replay {
                attachment: reader.id.clone(),
                after,
            }),
        );
        state
            .server
            .control(&connection, control, &state.authorizer, now())
            .await?;
    }
    let credential_expiry = identity
        .expires_at_millis
        .into_iter()
        .chain(connection.expires_at_millis())
        .min();
    Ok(Subscription {
        state,
        connection,
        reader,
        credential_expiry,
    })
}

/// Subscribes a single reader. A revoked, expired, or discontinuous open
/// stream ends rather than skipping records; a replay request returns typed
/// gap details on the next attempt.
pub async fn events<A, U>(
    State(state): State<Shared<A, U>>,
    Path(session): Path<String>,
    headers: HeaderMap,
) -> Response
where
    A: Authorizer + Send + Sync + 'static,
    U: Authenticator + Send + Sync + 'static,
{
    let subscription = match subscribe(state, &session, &headers).await {
        Ok(s) => s,
        Err(e) => return error(e),
    };
    let stream = futures_util::stream::unfold(subscription, |s| async move {
        let event = s.next().await?;
        Some((Ok::<_, Infallible>(event), s))
    });
    (
        [
            (CACHE_CONTROL, "no-store"),
            (
                axum::http::HeaderName::from_static("x-accel-buffering"),
                "no",
            ),
        ],
        Sse::new(stream).keep_alive(KeepAlive::default()),
    )
        .into_response()
}
