//! Fixed identity for loopback peer and process restart tests.
pub const TOKEN: &str = "alice";
#[derive(Clone)]
pub struct Authenticator;

impl raep_ports::Authenticator for Authenticator {
    type Error = raep_http::auth::AuthError;

    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            if credential != TOKEN {
                return Err(raep_http::auth::AuthError::Invalid);
            }
            Ok(raep_ports::Authentication {
                principal: raep_reference::Principal {
                    subject: raep_reference::SubjectId::new(TOKEN)
                        .map_err(|_| raep_http::auth::AuthError::Invalid)?,
                    tenant: None,
                },
                expires_at_millis: None,
            })
        })
    }

    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        self.authenticate(credential)
    }
}

#[derive(Clone)]
#[allow(dead_code)]
pub struct AllowAlice;

impl raep_ports::Authorizer<raep_reference::ReferenceResource> for AllowAlice {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        principal: &'a raep_reference::Principal,
        _scope: &'a raep_ports::ScopeCheck<raep_reference::ReferenceResource>,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        Box::pin(async move {
            Ok(
                if principal.subject.as_str() == TOKEN && principal.tenant.is_none() {
                    raep_ports::Authorization::Allowed
                } else {
                    raep_ports::Authorization::Denied {
                        reason: "not granted".to_owned(),
                    }
                },
            )
        })
    }
}
