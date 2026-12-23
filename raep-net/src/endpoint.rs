//! Credential and destination are pinned together; requests never follow redirects.
use super::{http::Http, websocket::Socket, Binding, Error, NetworkCarrier, Result};
use raep_types::Domain;
use reqwest::{header::HeaderValue, Url};
use std::{net::IpAddr, time::Duration};

/// Local upper bounds. The server can lower, never raise the frame bound.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Maximum JSON bytes per frame. Valid range: 1 to 16 MiB.
    pub frame_bytes: usize,
    /// Establishment deadline including TLS and WS upgrade.
    pub connect_timeout: Duration,
    /// Deadline per complete receive, send or shutdown. Includes keepalives.
    pub io_timeout: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            frame_bytes: raep_transport::DEFAULT_MAX_FRAME_BYTES,
            connect_timeout: Duration::from_secs(10),
            io_timeout: Duration::from_secs(60),
        }
    }
}

/// Immutable destination and bearer. Deliberately lacks Debug and serialization.
#[derive(Clone)]
pub struct Endpoint {
    pub(super) origin: Url,
    pub(super) auth: HeaderValue,
    pub(super) limits: Limits,
}
impl Endpoint {
    /// Pin an HTTP(S) origin without paths, credentials, queries or fragments.
    /// Pass the bearer value without its scheme. HTTPS maps to WSS; plaintext
    /// requires a literal loopback IP. TLS verifies native roots and hostname.
    ///
    /// # Errors
    /// Returns [`super::NetworkError::Configuration`] for an invalid origin or token.
    pub fn new(origin: &str, bearer: &str) -> Result<Self> {
        if origin.len() > 2048
            || origin.chars().any(|c| c.is_whitespace() || c.is_control())
            || origin.contains(['@', '\\'])
            || bearer.is_empty()
            || bearer.len() > 8192
            || !bearer.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(Error::Configuration);
        }
        let (_, authority) = origin.split_once("://").ok_or(Error::Configuration)?;
        let authority = authority.strip_suffix('/').unwrap_or(authority);
        if authority.is_empty() || authority.contains('/') {
            return Err(Error::Configuration);
        }
        let url = Url::parse(origin).map_err(|_| Error::Configuration)?;
        let ip = url
            .host_str()
            .and_then(|host| host.trim_matches(['[', ']']).parse::<IpAddr>().ok());
        if !url.has_host()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || url.port() == Some(0)
            || !(url.scheme() == "https"
                || url.scheme() == "http" && ip.is_some_and(|ip| ip.is_loopback()))
        {
            return Err(Error::Configuration);
        }
        let mut auth =
            HeaderValue::from_str(&format!("Bearer {bearer}")).map_err(|_| Error::Configuration)?;
        auth.set_sensitive(true);
        Ok(Self {
            origin: url,
            auth,
            limits: Limits::default(),
        })
    }

    /// Override defaults before creating a connection.
    ///
    /// # Errors
    /// Rejects zero/oversized frames and deadlines outside (0, one hour].
    pub fn with_limits(mut self, limits: Limits) -> Result<Self> {
        if !(1..=16_777_216).contains(&limits.frame_bytes)
            || [limits.connect_timeout, limits.io_timeout]
                .into_iter()
                .any(|v| v.is_zero() || v > Duration::from_secs(3600))
        {
            return Err(Error::Configuration);
        }
        self.limits = limits;
        Ok(self)
    }

    /// Open a WS carrier with the RAEP 2 subprotocol. Call Client::connect next.
    ///
    /// # Errors
    /// Fails on timeout, TLS, transport or subprotocol mismatch.
    pub async fn websocket<D: Domain>(&self) -> Result<NetworkCarrier<D>> {
        let socket = tokio::time::timeout(self.limits.connect_timeout, Socket::open(self))
            .await
            .map_err(|_| Error::Deadline)??;
        Ok(NetworkCarrier::new(
            Binding::Socket(Box::new(socket)),
            self.limits,
        ))
    }

    /// Fetch a bounded Hello and prepare an HTTP command / SSE connection.
    ///
    /// # Errors
    /// Fails on timeout, TLS, HTTP rejection or invalid framing.
    pub async fn http_sse<D: Domain>(&self) -> Result<NetworkCarrier<D>> {
        let http = tokio::time::timeout(self.limits.connect_timeout, Http::open(self))
            .await
            .map_err(|_| Error::Deadline)??;
        Ok(NetworkCarrier::new(
            Binding::Http(Box::new(http)),
            self.limits,
        ))
    }

    pub(super) fn url(&self, path: &str) -> Url {
        let mut url = self.origin.clone();
        url.set_path(path);
        url
    }
}
