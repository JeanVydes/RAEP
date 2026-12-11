#![warn(missing_docs)]

//! Authentication and authorization adapters for RAEP carriers.
//!
//! The contracts are `raep-ports`': [`raep_ports::Authenticator`] proves who
//! the caller is and [`raep_ports::Authorizer`] decides whether that principal
//! may perform one operation on one resource. This module owns only the
//! carrier-facing projection - a verified [`Identity`] with its expiry, the
//! `Authorization` header parser and reference policy adapters - and never a
//! second contract.
//!
//! A capability, a resource id or a client-supplied identifier is never proof
//! of either fact.

use raep_ports::{Authentication, Principal};
use std::collections::BTreeMap;
use std::fmt;

/// A verified caller identity with its credential expiry.
#[derive(Clone, Debug, PartialEq)]
pub struct Identity {
    authentication: Authentication,
}

impl Identity {
    /// Wraps an already verified authentication result.
    ///
    /// This constructor does not verify anything: only an
    /// [`raep_ports::Authenticator`] may produce an identity from a
    /// credential.
    pub fn from_authentication(authentication: Authentication) -> Self {
        Self { authentication }
    }

    /// Returns the principal.
    pub fn principal(&self) -> &Principal {
        &self.authentication.principal
    }

    /// Returns the credential expiry in Unix milliseconds.
    pub fn expires_at_millis(&self) -> Option<i64> {
        self.authentication.expires_at_millis
    }

    /// Returns the principal's stable subject key, used for admission.
    ///
    /// The encoding is owned by [`Principal::subject_key`]; this method never
    /// re-derives it.
    pub fn subject(&self) -> String {
        self.principal().subject_key()
    }

    /// Returns whether the identity has expired at a timestamp.
    pub fn is_expired(&self, now_millis: i64) -> bool {
        self.expires_at_millis()
            .is_some_and(|expires| now_millis >= expires)
    }
}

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

impl raep_ports::Authorizer for AllowAll {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        _principal: &'a str,
        _scope: &'a raep_domain::Scope,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        Box::pin(async { Ok(raep_ports::Authorization::Allowed) })
    }
}

/// A minimal in-memory policy for the reference deployment.
///
/// Grants are exact `(principal subject, scope, resource)` triples, or `*` for
/// a wildcard component. Production deployments supply their own
/// [`raep_ports::Authorizer`].
#[derive(Clone, Debug, Default)]
pub struct StaticAuthorizer {
    grants: Vec<(String, String, String)>,
}

impl StaticAuthorizer {
    /// Creates an empty policy that denies everything.
    pub fn new() -> Self {
        Self::default()
    }

    /// Grants one operation on one resource to one principal.
    pub fn grant(
        &mut self,
        principal: impl Into<String>,
        operation: impl Into<String>,
        resource: impl Into<String>,
    ) {
        self.grants
            .push((principal.into(), operation.into(), resource.into()));
    }
}

fn matches(pattern: &str, value: &str) -> bool {
    pattern == "*" || pattern == value
}

impl raep_ports::Authorizer for StaticAuthorizer {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        principal: &'a str,
        scope: &'a raep_domain::Scope,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        // The carrier encodes the resource into the scope text as
        // `<operation>@<resource>`; an exact grant must match both.
        let (operation, resource) = scope
            .as_str()
            .split_once('@')
            .unwrap_or((scope.as_str(), ""));
        let allowed = self
            .grants
            .iter()
            .any(|(granted_principal, granted, granted_resource)| {
                matches(granted_principal, principal)
                    && matches(granted, operation)
                    && matches(granted_resource, resource)
            });
        Box::pin(async move {
            Ok(if allowed {
                raep_ports::Authorization::Allowed
            } else {
                raep_ports::Authorization::Denied {
                    reason: "the principal is not authorized for this operation".to_owned(),
                }
            })
        })
    }
}

/// Per-principal attachment accounting, so one caller cannot exhaust a
/// process-wide attachment budget.
#[derive(Clone, Debug, Default)]
pub struct AttachmentBudget {
    counts: BTreeMap<String, usize>,
}

impl AttachmentBudget {
    /// Records one attachment, failing past the per-principal bound.
    ///
    /// Returns `false` when the principal is at the limit; no count changes.
    pub fn acquire(&mut self, subject: &str, max: usize) -> bool {
        let count = self.counts.entry(subject.to_owned()).or_default();
        if *count >= max {
            return false;
        }
        *count += 1;
        true
    }

    /// Releases one attachment.
    pub fn release(&mut self, subject: &str) {
        if let Some(count) = self.counts.get_mut(subject) {
            *count = count.saturating_sub(1);
        }
    }

    /// Returns the current count for a principal.
    pub fn count(&self, subject: &str) -> usize {
        self.counts.get(subject).copied().unwrap_or(0)
    }
}
