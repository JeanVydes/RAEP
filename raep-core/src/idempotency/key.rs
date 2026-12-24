//! Stable operation identity across principal, resource, invocation and lifetime.
use super::AdmissionLifetime;
use raep_types::{InvocationId, Principal, ResourceRef};
use serde::{Deserialize, Serialize};

/// The identity of one admitted operation.
///
/// It binds the authenticated principal, the resource the operation acts on
/// and the caller-supplied operation identifier. Two principals can never
/// share an entry, and the same identifier on another resource is a different
/// operation.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationKey<R> {
    principal: Principal,
    resource: ResourceRef<R>,
    invocation: InvocationId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lifetime: Option<AdmissionLifetime>,
}
impl<R> OperationKey<R> {
    /// Binds an invocation to an authenticated principal and authorized resource.
    pub fn new(principal: Principal, resource: ResourceRef<R>, invocation: InvocationId) -> Self {
        Self {
            principal,
            resource,
            invocation,
            lifetime: None,
        }
    }
    /// Qualifies a key by its verified original lifetime. A namespace is not authority.
    #[must_use]
    pub fn in_lifetime(mut self, lifetime: AdmissionLifetime) -> Self {
        self.lifetime = Some(lifetime);
        self
    }

    /// Original admission namespace; absent for ordinary operations.
    pub fn lifetime(&self) -> Option<&AdmissionLifetime> {
        self.lifetime.as_ref()
    }

    /// Structural subject and tenant; never flattened to delimited text.
    pub fn principal(&self) -> &Principal {
        &self.principal
    }
    /// Resource on which the invocation acts.
    pub fn resource(&self) -> &ResourceRef<R> {
        &self.resource
    }
    /// Stable invocation reused across request retries.
    pub fn invocation(&self) -> &InvocationId {
        &self.invocation
    }
}

impl<R> std::fmt::Debug for OperationKey<R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OperationKey")
            .field("principal", &self.principal)
            .field("resource", &self.resource)
            .field("invocation", &self.invocation)
            .field("lifetime", &self.lifetime)
            .finish()
    }
}
