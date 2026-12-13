#![warn(missing_docs)]

//! Authorization port.
//!
//! This is the single authorization contract of `raep-ports`: a principal and
//! a required scope are evaluated by one authority, and the answer is
//! [`Authorization`]. Identity verification is a separate boundary
//! ([`crate::Authenticator`]); a capability is never a grant.

use crate::{AdapterError, Authorization, BoxFuture};
use raep_types::{OperationContractId, Principal, ResourceRef, Scope};

/// A decision is bound to a resource and, for extension calls, an exact contract.
/// Neither a capability nor a descriptor is proof of permission.
#[derive(Clone, Debug, PartialEq)]
pub struct ScopeCheck {
    /// Required scope for this action.
    pub scope: Scope,
    /// Actual resource, never inferred from an untrusted display name.
    pub resource: ResourceRef,
    /// Only extension operations carry a contract.
    pub operation: Option<OperationContractId>,
}

/// Authorization port for sessions, tools and management operations.
pub trait Authorizer {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Checks whether a principal has a required scope.
    fn authorize<'a>(
        &'a self,
        principal: &'a Principal,
        scope: &'a ScopeCheck,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>>;
}
