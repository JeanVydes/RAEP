//! HTTP endpoints issuing and revoking opt-in browser session cookies.
use crate::{
    commands::error,
    cookie_auth::CookieSessions,
    state::{failure, now, Shared},
};
use axum::{
    extract::State,
    http::{header::COOKIE, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use raep_ports::Authenticator;
use raep_types::{Domain, ProtocolError, StandardErrorCode as Code};

/// Maximum accepted byte length for an incoming session cookie value.
const MAX_COOKIE_VALUE_BYTES: usize = 128;

pub(crate) fn valid_cookie_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

pub(crate) fn extract_cookie<'a>(
    headers: &'a HeaderMap,
    name: &str,
) -> Result<Option<&'a str>, ProtocolError> {
    let mut found: Option<&'a str> = None;
    for header_value in headers.get_all(COOKIE) {
        let raw = header_value
            .to_str()
            .map_err(|_| failure(Code::MalformedRequest, "malformed cookie header"))?;
        for pair in raw.split(';').map(str::trim).filter(|p| !p.is_empty()) {
            let (k, v) = pair
                .split_once('=')
                .ok_or_else(|| failure(Code::MalformedRequest, "malformed cookie pair"))?;
            if k.trim() != name {
                continue;
            }
            if found.is_some() {
                return Err(failure(Code::MalformedRequest, "duplicate session cookie"));
            }
            let value = v.trim();
            if value.is_empty() || value.len() > MAX_COOKIE_VALUE_BYTES {
                return Err(failure(Code::MalformedRequest, "invalid session cookie"));
            }
            found = Some(value);
        }
    }
    Ok(found)
}

/// Mints a session cookie from an `Authorization: Bearer` credential.
///
/// If an `Origin` header is present, it must match the configured allowlist.
/// Never echoes the cookie token in the response body.
pub(crate) async fn create<D: Domain, A, U: Authenticator>(
    State(state): State<Shared<D, A, U>>,
    headers: HeaderMap,
) -> Response {
    let Some(sessions) = state.cookie_sessions.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if headers.contains_key(axum::http::header::ORIGIN) {
        if let Err(e) = sessions.policy().check_origin(&headers) {
            return error(e);
        }
    }
    let identity = match state.authenticate_bearer(&headers).await {
        Ok(id) => id,
        Err(e) => return error(e),
    };
    let (token, expires_at_millis) = match sessions.issue(identity, now()) {
        Ok(pair) => pair,
        Err(e) => return error(e),
    };
    let cookie = match sessions.policy().set_cookie_header(&token) {
        Ok(value) => value,
        Err(e) => return error(e),
    };
    let mut out = HeaderMap::new();
    CookieSessions::apply_header(&mut out, cookie);
    (
        StatusCode::CREATED,
        out,
        Json(serde_json::json!({ "expires_at_millis": expires_at_millis })),
    )
        .into_response()
}

/// Revokes the active session cookie immediately (requires allowed `Origin`).
pub(crate) async fn delete<D: Domain, A, U: Authenticator>(
    State(state): State<Shared<D, A, U>>,
    headers: HeaderMap,
) -> Response {
    let Some(sessions) = state.cookie_sessions.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let key = match sessions.authenticate(&headers) {
        Ok(Some((key, _))) => key,
        Ok(None) => return error(failure(Code::Unauthorized, "authentication required")),
        Err(e) => return error(e),
    };
    sessions.revoke(&key);
    let cookie = match sessions.policy().clear_cookie_header() {
        Ok(value) => value,
        Err(e) => return error(e),
    };
    let mut out = HeaderMap::new();
    CookieSessions::apply_header(&mut out, cookie);
    (StatusCode::NO_CONTENT, out).into_response()
}
