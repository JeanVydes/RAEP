#![warn(missing_docs)]

//! Authentication and authorization for RAEP carriers.
//!
//! Identity verification and authorization are separate: an
//! [`Authenticator`] proves who the caller is, and an [`Authorizer`] decides
//! whether that principal may perform one operation on one resource. A
//! capability, a resource id or a client-supplied identifier is never proof of
//! either.
//!
//! The default HTTP composition uses [`AllowAll`] for authorization so a local
//! reference server is usable, and requires an explicit [`Authenticator`]:
//! there is no anonymous fallback.

use raep_ports::Principal;
use std::collections::BTreeMap;
use std::fmt;

/// A verified caller identity.
#[derive(Clone, Debug, PartialEq)]
pub struct Identity {
    principal: Principal,
    expires_at_millis: Option<i64>,
}

impl Identity {
    /// Wraps an already verified principal.
    ///
    /// This constructor does not verify anything: only an [`Authenticator`]
    /// may produce an identity from a credential. It is public so adapters
    /// outside this crate can return their verified result.
    pub fn new(principal: Principal, expires_at_millis: Option<i64>) -> Self {
        Self {
            principal,
            expires_at_millis,
        }
    }

    /// Returns the principal.
    pub fn principal(&self) -> &Principal {
        &self.principal
    }

    /// Returns the credential expiry in Unix milliseconds.
    pub fn expires_at_millis(&self) -> Option<i64> {
        self.expires_at_millis
    }

    /// Returns the principal's stable subject key, used for admission.
    ///
    /// The encoding is owned by [`Principal::subject_key`]; this method never
    /// re-derives it.
    pub fn subject(&self) -> String {
        self.principal.subject_key()
    }

    /// Returns whether the identity has expired at a timestamp.
    pub fn is_expired(&self, now_millis: i64) -> bool {
        self.expires_at_millis
            .is_some_and(|expires| now_millis >= expires)
    }
}

/// Authentication failures.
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

/// Verifies a credential and returns its identity.
pub trait Authenticator {
    /// Adapter-specific failure.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Verifies one credential.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError`] for a missing, malformed or invalid credential.
    fn authenticate(&self, credential: &str) -> Result<Identity, Self::Error>;
}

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

/// One authorization decision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Decision {
    /// The operation is permitted.
    Allow,
    /// The operation is denied with a safe reason.
    Deny {
        /// Reason safe to return to the caller.
        reason: String,
    },
}

/// Decides whether a principal may run an operation on a resource.
pub trait Authorizer {
    /// Adapter-specific failure.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Evaluates one request.
    ///
    /// # Errors
    ///
    /// Returns an adapter error when the policy cannot be evaluated; callers
    /// fail closed.
    fn authorize(
        &self,
        identity: &Identity,
        operation: &str,
        resource: &str,
    ) -> Result<Decision, Self::Error>;
}

/// An authorization policy that allows every authenticated principal.
///
/// It is the reference deployment's policy, not a production default: a
/// deployment that needs restrictions supplies its own [`Authorizer`].
#[derive(Clone, Copy, Debug, Default)]
pub struct AllowAll;

impl Authorizer for AllowAll {
    type Error = std::convert::Infallible;

    fn authorize(
        &self,
        _identity: &Identity,
        _operation: &str,
        _resource: &str,
    ) -> Result<Decision, Self::Error> {
        Ok(Decision::Allow)
    }
}

/// A minimal in-memory policy for the reference deployment.
///
/// Grants are exact `(principal subject, operation, resource)` triples, or `*`
/// for a wildcard component. Production deployments supply their own
/// [`Authorizer`].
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

impl Authorizer for StaticAuthorizer {
    type Error = std::convert::Infallible;

    fn authorize(
        &self,
        identity: &Identity,
        operation: &str,
        resource: &str,
    ) -> Result<Decision, Self::Error> {
        let subject = identity.subject();
        let allowed = self.grants.iter().any(|(principal, granted, scope)| {
            matches(principal, &subject) && matches(granted, operation) && matches(scope, resource)
        });
        Ok(if allowed {
            Decision::Allow
        } else {
            Decision::Deny {
                reason: "the principal is not authorized for this operation".to_owned(),
            }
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
