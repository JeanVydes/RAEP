#![warn(missing_docs)]

use crate::{AdapterError, BoxFuture};

pub use raep_types::Principal;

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
