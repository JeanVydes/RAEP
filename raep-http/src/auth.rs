#![warn(missing_docs)]

//! Authentication and authorization adapters for RAEP carriers.
//!
//! The contracts are `raep-ports`': [`raep_ports::Authenticator`] proves who
//! the caller is and [`raep_ports::Authorizer`] decides whether that principal
//! may perform one operation on one resource. This module owns only the
//! authentication header and the optional explicit reference policy.
use raep_types::Principal;
use std::fmt;
/// Authentication header failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AuthError {
    /// No credential was presented.
    Missing,
    /// The credential is invalid or expired.
    Invalid,
    /// The header is not a bearer credential.
    Malformed,
}

impl fmt::Display for AuthError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Missing => "authentication is required",
            Self::Invalid => "the credential is invalid or expired",
            Self::Malformed => "the credential is malformed",
        })
    }
}

impl std::error::Error for AuthError {}

/// Extracts a bearer credential from an `Authorization` header value.
///
/// # Errors
///
/// Returns [`AuthError::Missing`] for an absent value and
/// [`AuthError::Malformed`] when the scheme is not bearer.
pub fn bearer_credential(header: Option<&str>) -> Result<&str, AuthError> {
    let value = header.ok_or(AuthError::Missing)?;
    let (scheme, credential) = value.split_once(' ').ok_or(AuthError::Malformed)?;
    if !scheme.eq_ignore_ascii_case("bearer") || credential.is_empty() {
        return Err(AuthError::Malformed);
    }
    Ok(credential)
}

/// An authorization policy that allows every authenticated principal.
///
/// It is the reference deployment's policy, not a production default: a
/// deployment that needs restrictions supplies its own
/// [`raep_ports::Authorizer`].
#[derive(Clone, Copy, Debug, Default)]
pub struct AllowAll;

impl<R> raep_ports::Authorizer<R> for AllowAll {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        _principal: &'a Principal,
        _scope: &'a raep_ports::ScopeCheck<R>,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        Box::pin(async { Ok(raep_ports::Authorization::Allowed) })
    }
}
