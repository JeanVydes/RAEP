#![warn(missing_docs)]

//! Authorization port.
//!
//! This is the single authorization contract of `raep-ports`: a principal and
//! a required scope are evaluated by one authority, and the answer is
//! [`Authorization`]. Identity verification is a separate boundary
//! ([`crate::Authenticator`]); a capability is never a grant.

use crate::{AdapterError, Authorization, BoxFuture};
use raep_domain::Scope;

/// Authorization port for sessions, tools and management operations.
pub trait Authorizer {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Checks whether a principal has a required scope.
    fn authorize<'a>(
        &'a self,
        principal: &'a str,
        scope: &'a Scope,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>>;
}
