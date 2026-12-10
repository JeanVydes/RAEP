#![warn(missing_docs)]

use crate::{AdapterError, BoxFuture};

/// Authenticated caller identity.
#[derive(Clone, Debug, PartialEq)]
pub struct Principal {
    /// Stable subject identifier.
    pub subject: String,
    /// Tenant or organization boundary.
    pub tenant: Option<String>,
    /// Provider-specific claims.
    pub claims: serde_json::Value,
}

impl Principal {
    /// Builds a principal from its parts.
    pub fn new(
        subject: impl Into<String>,
        tenant: Option<String>,
        claims: serde_json::Value,
    ) -> Self {
        Self {
            subject: subject.into(),
            tenant,
            claims,
        }
    }

    /// Returns the stable subject key used by admission, authorization and
    /// idempotency.
    ///
    /// It is the single owner of the encoding, so no two layers can disagree
    /// about what one principal is called. The encoding is unambiguous:
    ///
    /// - without a tenant, the key is the subject unchanged;
    /// - with a tenant, the key is `<tenant-chars>:<tenant>:<subject>`, so
    ///   `("a", "b/c")` and `("a/b", "c")` never produce the same key, and a
    ///   subject is never confused with a tenant boundary.
    ///
    /// ```
    /// use raep_ports::Principal;
    ///
    /// let plain = Principal::new("user", None, serde_json::Value::Null);
    /// assert_eq!(plain.subject_key(), "user");
    /// let scoped = Principal::new("user", Some("acme".to_owned()), serde_json::Value::Null);
    /// assert_eq!(scoped.subject_key(), "4:acme:user");
    /// assert_ne!(
    ///     Principal::new("b/c", Some("a".to_owned()), serde_json::Value::Null).subject_key(),
    ///     Principal::new("c", Some("a/b".to_owned()), serde_json::Value::Null).subject_key(),
    /// );
    /// ```
    pub fn subject_key(&self) -> String {
        match &self.tenant {
            Some(tenant) => format!("{}:{tenant}:{}", tenant.chars().count(), self.subject),
            None => self.subject.clone(),
        }
    }
}

/// Authentication result.
#[derive(Clone, Debug, PartialEq)]
pub struct Authentication {
    /// Authenticated principal.
    pub principal: Principal,
    /// Token expiry in Unix milliseconds, if known.
    pub expires_at_millis: Option<i64>,
}

/// Validates connection and refresh credentials.
pub trait Authenticator {
    /// Adapter-specific authentication failure.
    type Error: AdapterError;

    /// Authenticates a credential without retaining it.
    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<Authentication, Self::Error>>;

    /// Refreshes an expiring credential.
    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<Authentication, Self::Error>>;
}

/// Authorization result shared by security adapters.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Authorization {
    /// The operation is allowed.
    Allowed,
    /// The operation is denied.
    Denied {
        /// Safe denial reason.
        reason: String,
    },
}
