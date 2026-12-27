//! Opt-in session cookie authentication for browser clients.
//!
//! Browsers cannot attach `Authorization: Bearer` headers to `new WebSocket(...)`.
//! When explicitly configured via [`CookieSessionPolicy`], `raep-http` exposes:
//!
//! - `POST /raep/v3/session`: authenticated with `Authorization: Bearer`, mints
//!   an opaque random session cookie (`HttpOnly; SameSite=Strict; Path=/raep/v3`,
//!   plus `Secure` unless [`CookieSecurity::LoopbackHttp`] is explicitly chosen).
//! - `DELETE /raep/v3/session`: requires an allowed `Origin` and valid cookie,
//!   deletes the server-side session record immediately, and clears the cookie.
//!
//! Every cookie-authenticated request (WebSocket upgrade, HTTP commands, SSE,
//! connection release, and session logout) requires an exact `Origin` match
//! against the configured non-empty allowlist. Raw cookie tokens are never
//! stored: the bounded table indexes entries by SHA-256 digest.
use crate::cookie_session::{extract_cookie, valid_cookie_name};
use crate::state::{failure, header, now};
use axum::http::{
    header::{ORIGIN, SET_COOKIE},
    HeaderMap, HeaderValue,
};
use raep_ports::Authentication;
use raep_types::{ProtocolError, StandardErrorCode as Code};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::Mutex,
    time::Duration,
};
use uuid::Uuid;

/// Default cookie name for browser sessions.
pub const DEFAULT_COOKIE_NAME: &str = "raep_session";
/// Prefix scoping the session cookie strictly to RAEP v3 endpoints.
const COOKIE_PATH: &str = "/raep/v3";

/// Controls whether the `Secure` attribute is emitted on session cookies.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CookieSecurity {
    /// Emit `Secure` (required for production HTTPS deployments).
    Secure,
    /// Omit `Secure` strictly for explicit local loopback HTTP testing.
    LoopbackHttp,
}

/// Configuration for opt-in browser session cookies.
#[derive(Clone, Debug)]
pub struct CookieSessionPolicy {
    name: String,
    allowed_origins: BTreeSet<String>,
    security: CookieSecurity,
    max_sessions: NonZeroUsize,
    ttl_millis: i64,
}

impl CookieSessionPolicy {
    /// Builds a validated cookie policy with an explicit non-empty origin allowlist.
    ///
    /// # Errors
    ///
    /// Rejects invalid cookie names, empty or wildcard origins, and invalid TTLs.
    pub fn new(
        name: impl Into<String>,
        allowed_origins: impl IntoIterator<Item = String>,
        security: CookieSecurity,
        max_sessions: NonZeroUsize,
        ttl: Duration,
    ) -> Result<Self, &'static str> {
        let name = name.into();
        if !valid_cookie_name(&name) {
            return Err("invalid session cookie name");
        }
        let origins: BTreeSet<String> = allowed_origins.into_iter().collect();
        if origins.is_empty() {
            return Err("cookie session policy requires at least one allowed origin");
        }
        for origin in &origins {
            if origin.is_empty()
                || origin == "*"
                || (!origin.starts_with("https://") && !origin.starts_with("http://"))
                || origin.contains(char::is_whitespace)
                || origin.ends_with('/')
            {
                return Err("allowed origin must be an exact scheme://host[:port] value");
            }
        }
        let ttl_millis = i64::try_from(ttl.as_millis()).map_err(|_| "cookie ttl overflow")?;
        if ttl_millis < 1_000 {
            return Err("cookie ttl must be at least 1 second");
        }
        Ok(Self {
            name,
            allowed_origins: origins,
            security,
            max_sessions,
            ttl_millis,
        })
    }

    /// The configured cookie name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Checks whether an `Origin` header matches the explicit allowlist.
    pub(crate) fn check_origin(&self, headers: &HeaderMap) -> Result<(), ProtocolError> {
        let origin = header(headers, ORIGIN.as_str())?
            .ok_or_else(|| failure(Code::Forbidden, "origin header required for cookie auth"))?;
        if !self.allowed_origins.contains(origin) {
            return Err(failure(Code::Forbidden, "origin is not allowed"));
        }
        Ok(())
    }

    /// Formats the `Set-Cookie` header value to issue a session cookie.
    pub(crate) fn set_cookie_header(&self, token: &str) -> Result<HeaderValue, ProtocolError> {
        let max_age = u64::try_from(self.ttl_millis)
            .map(Duration::from_millis)
            .map_or(0, |d| d.as_secs());
        self.format_cookie(token, max_age)
    }

    /// Formats the `Set-Cookie` header value that clears the session cookie.
    pub(crate) fn clear_cookie_header(&self) -> Result<HeaderValue, ProtocolError> {
        self.format_cookie("", 0)
    }

    fn format_cookie(&self, value: &str, max_age: u64) -> Result<HeaderValue, ProtocolError> {
        let secure = match self.security {
            CookieSecurity::Secure => "; Secure",
            CookieSecurity::LoopbackHttp => "",
        };
        let raw = format!(
            "{}={value}; Path={COOKIE_PATH}; HttpOnly; SameSite=Strict; Max-Age={max_age}{secure}",
            self.name
        );
        HeaderValue::from_str(&raw)
            .map_err(|_| failure(Code::BackendFailure, "failed to encode session cookie"))
    }
}

/// SHA-256 digest identifying a live cookie session without storing the token.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct SessionKey([u8; 32]);

impl SessionKey {
    fn of(token: &str) -> Self {
        let digest = Sha256::digest(token.as_bytes());
        let mut bytes = [0u8; 32];
        bytes.copy_from_slice(&digest);
        Self(bytes)
    }
}

struct SessionRecord {
    identity: Authentication,
    expires_at_millis: i64,
}

/// Bounded in-memory table of active cookie sessions keyed by SHA-256 digest.
pub(crate) struct CookieSessions {
    policy: CookieSessionPolicy,
    entries: Mutex<BTreeMap<SessionKey, SessionRecord>>,
}

impl CookieSessions {
    pub(crate) fn new(policy: CookieSessionPolicy) -> Self {
        Self {
            policy,
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    pub(crate) fn policy(&self) -> &CookieSessionPolicy {
        &self.policy
    }

    /// Issues an opaque random cookie value and records its SHA-256 digest.
    pub(crate) fn issue(
        &self,
        identity: Authentication,
        issued_at_millis: i64,
    ) -> Result<(String, i64), ProtocolError> {
        let mut expires = issued_at_millis
            .checked_add(self.policy.ttl_millis)
            .ok_or_else(|| failure(Code::Timeout, "session expiry overflow"))?;
        if let Some(auth_expiry) = identity.expires_at_millis {
            expires = expires.min(auth_expiry);
        }
        if expires <= issued_at_millis {
            return Err(failure(Code::Unauthorized, "credential already expired"));
        }
        // Two v4 UUIDs provide 244 random bits without adding a new RNG crate.
        let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let key = SessionKey::of(&token);
        let mut map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.retain(|_, record| record.expires_at_millis > issued_at_millis);
        if map.len() >= self.policy.max_sessions.get() {
            return Err(failure(
                Code::ResourceExhausted,
                "cookie session limit exceeded",
            ));
        }
        map.insert(
            key,
            SessionRecord {
                identity,
                expires_at_millis: expires,
            },
        );
        Ok((token, expires))
    }

    /// Extracts and validates the session cookie if present (with mandatory `Origin`).
    pub(crate) fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> Result<Option<(SessionKey, Authentication)>, ProtocolError> {
        let Some(token) = extract_cookie(headers, &self.policy.name)? else {
            return Ok(None);
        };
        self.policy.check_origin(headers)?;
        let current = now();
        let key = SessionKey::of(token);
        let mut map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(record) = map.get(&key) else {
            return Err(failure(Code::Unauthorized, "invalid or expired session"));
        };
        if record.expires_at_millis <= current {
            map.remove(&key);
            return Err(failure(Code::Unauthorized, "invalid or expired session"));
        }
        let mut identity = record.identity.clone();
        identity.expires_at_millis = Some(match identity.expires_at_millis {
            Some(existing) => existing.min(record.expires_at_millis),
            None => record.expires_at_millis,
        });
        Ok(Some((key, identity)))
    }

    /// Returns true if the session still exists and has not expired.
    pub(crate) fn is_live(&self, key: &SessionKey, current_millis: i64) -> bool {
        let mut map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match map.get(key) {
            Some(record) if record.expires_at_millis > current_millis => true,
            Some(_) => {
                map.remove(key);
                false
            }
            None => false,
        }
    }

    /// Revokes the session immediately.
    pub(crate) fn revoke(&self, key: &SessionKey) {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(key);
    }

    pub(crate) fn apply_header(headers: &mut HeaderMap, value: HeaderValue) {
        headers.insert(SET_COOKIE, value);
        headers.insert(
            axum::http::header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        );
    }
}
