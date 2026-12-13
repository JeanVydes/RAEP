#![warn(missing_docs)]

use raep_ports::{Authorization, Authorizer};
use raep_ports::{Principal, ScopeCheck};

use std::convert::Infallible;

/// In-memory allow-list authorizer.
#[derive(Clone, Debug, Default)]
pub struct MemoryAuthorizer {
    grants: Vec<(Principal, ScopeCheck)>,
}

impl MemoryAuthorizer {
    /// Grants one scope to a principal.
    pub fn grant(&mut self, principal: Principal, scope: ScopeCheck) {
        self.grants.push((principal, scope));
    }
}

impl Authorizer for MemoryAuthorizer {
    type Error = Infallible;

    fn authorize<'a>(
        &'a self,
        principal: &'a Principal,
        scope: &'a ScopeCheck,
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
