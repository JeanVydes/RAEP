//! HTTP POST transports one bounded typed frame. Negotiation does not grant access.
use crate::state::{failure, now, reject, status, Shared};
use axum::{
    body::Bytes,
    extract::State,
    http::{header::CONTENT_TYPE, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use raep_ports::{Authenticator, Authorizer};
use raep_types::{Control, Frame, ProtocolError, Response as Reply, StandardErrorCode as Code};

pub(crate) fn error(e: ProtocolError) -> Response {
    (status(&e), Json(e)).into_response()
}

pub(crate) async fn info<A, U: Authenticator>(
    State(state): State<Shared<A, U>>,
    headers: HeaderMap,
) -> Response {
    match state.authenticate(&headers).await {
        Ok(_) => encode(&state, Frame::Control(state.server.hello(now()))),
        Err(e) => error(e),
    }
}

pub(crate) async fn commands<A: Authorizer + Sync, U: Authenticator>(
    State(state): State<Shared<A, U>>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Response {
    let identity = match state.authenticate(&headers).await {
        Ok(a) => a,
        Err(e) => return error(e),
    };
    let Ok(frame) = state.codec.decode_text(&bytes) else {
        return error(failure(Code::MalformedRequest, "invalid frame"));
    };
    let id = frame.id().clone();
    let response = match frame {
        Frame::Control(control) if matches!(control.message, Control::Negotiate(_)) => state
            .negotiate(identity, control)
            .map(|(_, welcome)| welcome)
            .unwrap_or_else(|e| reject(id, e)),
        other => {
            let context = match state.connection(&identity, &headers) {
                Ok(c) => c,
                Err(e) => return error(e),
            };
            match other {
                Frame::Request(request) => Frame::Response(
                    state
                        .server
                        .dispatch(&context, request, &state.authorizer, now())
                        .await,
                ),
                Frame::Control(control) => match state
                    .server
                    .control(&context, control, &state.authorizer, now())
                    .await
                {
                    Ok(()) => return StatusCode::NO_CONTENT.into_response(),
                    Err(e) => reject(id, e),
                },
                Frame::Event(_) | Frame::Response(_) => reject(
                    id,
                    failure(Code::ProtocolViolation, "unexpected message direction"),
                ),
            }
        }
    };
    encode(&state, response)
}

fn encode<A, U>(state: &Shared<A, U>, response: Frame) -> Response {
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
pub(crate) async fn release<A, U: Authenticator>(
    State(state): State<Shared<A, U>>,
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
