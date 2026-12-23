#![warn(missing_docs)]

use raep_ports::{Authorization, Authorizer};
use raep_ports::{Principal, ScopeCheck};

use std::convert::Infallible;

/// In-memory allow-list authorizer for one domain resource representation.
#[derive(Clone, Debug)]
pub struct MemoryAuthorizer<R> {
    grants: Vec<(Principal, ScopeCheck<R>)>,
}

impl<R> Default for MemoryAuthorizer<R> {
    fn default() -> Self {
        Self { grants: Vec::new() }
    }
}

impl<R> MemoryAuthorizer<R> {
    /// Grants one scope to a principal.
    pub fn grant(&mut self, principal: Principal, scope: ScopeCheck<R>) {
        self.grants.push((principal, scope));
    }
}

impl<R: PartialEq> Authorizer<R> for MemoryAuthorizer<R> {
    type Error = Infallible;

    fn authorize<'a>(
        &'a self,
        principal: &'a Principal,
        scope: &'a ScopeCheck<R>,
    ) -> raep_ports::BoxFuture<'a, Result<Authorization, Self::Error>> {
        let allowed = self
            .grants
            .iter()
            .any(|(owner, grant)| owner == principal && grant == scope);
        Box::pin(async move {
            Ok(if allowed {
                Authorization::Allowed
            } else {
                Authorization::Denied {
                    reason: "required scope was not granted".to_owned(),
                }
            })
        })
    }
}
