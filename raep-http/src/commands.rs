//! HTTP POST transports one bounded typed frame. Negotiation does not grant access.
use crate::state::{connection_error, failure, now, reject, status, Reader, Shared};
use axum::{
    body::Bytes,
    extract::State,
    http::{header::CONTENT_TYPE, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use raep_ports::{Authenticator, Authorizer};
use raep_types::{
    Control, Domain, Envelope, Frame, FrameId, ProtocolError, Response as Reply,
    StandardErrorCode as Code,
};

const FIRST_USE_MILLIS: i64 = 30_000;

pub(crate) fn error(e: ProtocolError) -> Response {
    (status(&e), Json(e)).into_response()
}

pub(crate) async fn info<D: Domain, A, U: Authenticator>(
    State(state): State<Shared<D, A, U>>,
    headers: HeaderMap,
) -> Response {
    match state.authenticate(&headers).await {
        Ok(_) => encode(&state, Frame::Control(state.server.hello(now()))),
        Err(e) => error(e),
    }
}

pub(crate) async fn commands<D: Domain, A: Authorizer<D::Resource> + Sync, U: Authenticator>(
    State(state): State<Shared<D, A, U>>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Response {
    let identity = match state.authenticate(&headers).await {
        Ok(a) => a,
        Err(e) => return error(e),
    };
    let Ok(frame) = state.codec.decode_text::<D>(&bytes) else {
        return error(failure(Code::MalformedRequest, "invalid frame"));
    };
    let id = frame.id().clone();
    let response = match frame {
        Frame::Control(Envelope {
            message: Control::Negotiate(offer),
            ..
        }) => {
            let issued = now();
            let Some(deadline) = issued.checked_add(FIRST_USE_MILLIS) else {
                return error(failure(Code::Timeout, "connection deadline unavailable"));
            };
            match state
                .server
                .negotiate_unclaimed(identity, offer, issued, deadline)
            {
                Ok(welcome) => Frame::Control(Envelope::new(
                    FrameId::generate(),
                    now(),
                    (),
                    Control::Welcome(welcome),
                )),
                Err(e) => reject(id, connection_error(&e)),
            }
        }
        other => {
            let context = match state.connection(&identity, &headers) {
                Ok(c) => c,
                Err(e) => return error(e),
            };
            match other {
                Frame::Request(request) => {
                    let (response, delivery) = state
                        .server
                        .dispatch_ordered_with_delivery(
                            &context,
                            request,
                            &state.authorizer,
                            now(),
                            None,
                        )
                        .await;
                    let denied = match delivery {
                        Some(delivery) => state
                            .server
                            .check_invocation_delivery(
                                &state.authorizer,
                                &context,
                                &delivery,
                                now(),
                            )
                            .await
                            .err()
                            .map(raep_server::ServerError::protocol_error),
                        None => None,
                    };
                    if let Some(error) = denied {
                        reject(id, error)
                    } else {
                        Frame::Response(response)
                    }
                }
                Frame::Control(control) => {
                    // A POST cannot invalidate a batch already in flight on an
                    // active SSE/WS reader. Close SSE before POST replay, or
                    // reconnect SSE with Last-Event-ID on the same attachment.
                    let _claim = if let Control::Replay(replay) = &control.message {
                        if let Err(e) = state.server.attachment(&context, &replay.attachment) {
                            return encode(&state, reject(id, e));
                        }
                        match Reader::claim(&state, replay.attachment.clone()) {
                            Ok(reader) => Some(reader),
                            Err(e) => return encode(&state, reject(id, e)),
                        }
                    } else {
                        None
                    };
                    match state
                        .server
                        .control(&context, control, &state.authorizer, now())
                        .await
                    {
                        Ok(()) => return StatusCode::NO_CONTENT.into_response(),
                        Err(e) => reject(id, e),
                    }
                }
                Frame::Event(_) | Frame::Response(_) => reject(
                    id,
                    failure(Code::ProtocolViolation, "unexpected message direction"),
                ),
            }
        }
    };
    encode(&state, response)
}

fn encode<D: Domain, A, U>(state: &Shared<D, A, U>, response: Frame<D>) -> Response {
    let code = match &response {
        Frame::Response(answer) => match &answer.message {
            Reply::Rejected(e) => status(e),
            _ => StatusCode::OK,
        },
        _ => StatusCode::OK,
    };
    match state.codec.encode(&response) {
        Ok(encoded) => (code, [(CONTENT_TYPE, "application/json")], encoded).into_response(),
        Err(_) => {
            if let Frame::Control(raep_types::Envelope {
                message: Control::Welcome(welcome),
                ..
            }) = response
            {
                state.server.release_connection(&welcome.connection);
            }
            error(failure(
                Code::ResourceExhausted,
                "response exceeds frame limit",
            ))
        }
    }
}

/// Equivalent to closing the WS carrier. Does not close host sessions.
pub(crate) async fn release<D: Domain, A, U: Authenticator>(
    State(state): State<Shared<D, A, U>>,
    headers: HeaderMap,
) -> Response {
    let identity = match state.authenticate(&headers).await {
        Ok(v) => v,
        Err(e) => return error(e),
    };
    match state.connection(&identity, &headers) {
        Ok(context) => {
            state.server.release_connection(context.id());
            StatusCode::NO_CONTENT.into_response()
        }
        Err(e) => error(e),
    }
}
