//! One locally provisioned identity. Production deployments supply their own
//! authenticator and resource policy at this same boundary.
use raep_http::auth::AuthError;
use raep_ports::{Authentication, Authenticator, Authorization, Authorizer, BoxFuture, ScopeCheck};
use raep_reference::{
    AgentId, OperationContractId, Principal, ReferenceResource, ResourceRef, Scope, StandardScope,
};
use std::convert::Infallible;

#[derive(Clone)]
pub(super) struct LocalAccess {
    pub token: String,
    pub owner: Principal,
    pub agent: AgentId,
    pub contracts: [OperationContractId; 2],
}

impl Authenticator for LocalAccess {
    type Error = AuthError;
    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<Authentication, Self::Error>> {
        Box::pin(async move {
            if credential != self.token {
                return Err(AuthError::Invalid);
            }
            Ok(Authentication {
                principal: self.owner.clone(),
                expires_at_millis: None,
            })
        })
    }
    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<Authentication, Self::Error>> {
        self.authenticate(credential)
    }
}

impl Authorizer<ReferenceResource> for LocalAccess {
    type Error = Infallible;
    fn authorize<'a>(
        &'a self,
        principal: &'a Principal,
        check: &'a ScopeCheck<ReferenceResource>,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>> {
        // There is only one owner. Session access and resource membership
        // are checked again against the actual editor state on the host.
        let allowed = principal == &self.owner
            && match (&check.scope, &check.resource, &check.operation) {
                (Scope::Standard(StandardScope::Discover), ResourceRef::Server, op) => {
                    op.as_ref().is_none_or(|id| self.contracts.contains(id))
                }
                (
                    Scope::Standard(StandardScope::Control),
                    ResourceRef::Domain(ReferenceResource::Agent(id)),
                    None,
                ) => id == &self.agent,
                (
                    Scope::Standard(
                        StandardScope::Observe | StandardScope::Interact | StandardScope::Control,
                    ),
                    ResourceRef::Session(_),
                    None,
                )
                | (Scope::Standard(StandardScope::Control), ResourceRef::Execution(_), None) => {
                    true
                }
                (Scope::Extension(name), ResourceRef::Session(_), Some(id)) => {
                    name == &id.name && self.contracts.contains(id)
                }
                _ => false,
            };
        Box::pin(async move {
            Ok(if allowed {
                Authorization::Allowed
            } else {
                Authorization::Denied {
                    reason: "not part of this editor".into(),
                }
            })
        })
    }
}
