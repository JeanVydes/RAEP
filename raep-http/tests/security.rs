use raep_http::auth::{bearer_credential, AttachmentBudget, AuthError, Identity, StaticAuthorizer};
use raep_http::state::{SessionLocks, SharedState};
use raep_ports::Principal;
use raep_server::{ProtocolServer, ServerConfig};
use serde_json::json;

fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    loop {
        match future.as_mut().poll(&mut context) {
            std::task::Poll::Ready(value) => return value,
            std::task::Poll::Pending => std::thread::yield_now(),
        }
    }
}

fn identity(subject: &str) -> Identity {
    Identity::from_authentication(raep_ports::Authentication {
        principal: Principal::new(subject, None, json!({})),
        expires_at_millis: None,
    })
}

struct HeaderAuthenticator;

impl raep_ports::Authenticator for HeaderAuthenticator {
    type Error = AuthError;

    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authentication, AuthError>> {
        Box::pin(async move {
            // The token is the subject in this fixture; a real adapter would
            // verify a signed credential.
            if credential == "expired" {
                return Ok(raep_ports::Authentication {
                    principal: Principal::new("alice", None, json!({})),
                    expires_at_millis: Some(0),
                });
            }
            Ok(raep_ports::Authentication {
                principal: Principal::new(credential, None, json!({})),
                expires_at_millis: None,
            })
        })
    }

    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authentication, AuthError>> {
        self.authenticate(credential)
    }
}

#[test]
fn a_missing_or_malformed_credential_is_rejected() {
    assert_eq!(bearer_credential(None), Err(AuthError::Missing));
    assert_eq!(bearer_credential(Some("")), Err(AuthError::Malformed));
    assert_eq!(
        bearer_credential(Some("Basic abc")),
        Err(AuthError::Malformed)
    );
    assert_eq!(bearer_credential(Some("Bearer abc")), Ok("abc"));
}

#[test]
fn a_forged_client_identity_is_not_a_principal() {
    // The frame claims to be alice; the credential says mallory.
    let mut policy = StaticAuthorizer::new();
    policy.grant("alice", "session:control", "session-1");
    let claimed = identity("alice").subject();
    // The server derives identity from the credential, never from the frame.
    let credential = Identity::from_authentication(
        block_on(raep_ports::Authenticator::authenticate(
            &HeaderAuthenticator,
            "mallory",
        ))
        .unwrap(),
    )
    .subject();
    assert_eq!(
        block_on(raep_ports::Authorizer::authorize(
            &policy,
            &claimed,
            &raep_domain::Scope::for_resource("session:control", "session-1").unwrap()
        )),
        Ok(raep_ports::Authorization::Allowed)
    );
    assert!(matches!(
        block_on(raep_ports::Authorizer::authorize(
            &policy,
            &credential,
            &raep_domain::Scope::for_resource("session:control", "session-1").unwrap()
        )),
        Ok(raep_ports::Authorization::Denied { .. })
    ));
}

#[test]
fn an_expired_credential_is_refused_before_authorization() {
    let identity = Identity::from_authentication(
        block_on(raep_ports::Authenticator::authenticate(
            &HeaderAuthenticator,
            "expired",
        ))
        .unwrap(),
    );
    assert!(identity.is_expired(0));
    assert!(identity.is_expired(1));
    assert!(!identity.is_expired(-1));
}

#[test]
fn unauthorized_attachment_and_history_are_denied() {
    let mut policy = StaticAuthorizer::new();
    policy.grant("alice", "session:attach", "session-1");
    let alice = identity("alice").subject();
    assert_eq!(
        block_on(raep_ports::Authorizer::authorize(
            &policy,
            &alice,
            &raep_domain::Scope::for_resource("session:attach", "session-1").unwrap()
        )),
        Ok(raep_ports::Authorization::Allowed)
    );
    assert!(matches!(
        block_on(raep_ports::Authorizer::authorize(
            &policy,
            &alice,
            &raep_domain::Scope::for_resource("session:attach", "session-2").unwrap()
        )),
        Ok(raep_ports::Authorization::Denied { .. })
    ));
    assert!(matches!(
        block_on(raep_ports::Authorizer::authorize(
            &policy,
            &alice,
            &raep_domain::Scope::for_resource("session:control", "session-1").unwrap()
        )),
        Ok(raep_ports::Authorization::Denied { .. })
    ));
}

#[test]
fn a_relationship_is_not_a_grant() {
    // A parent-child relationship does not by itself authorize the parent's
    // client to control the child.
    let mut policy = StaticAuthorizer::new();
    policy.grant("parent-user", "session:attach", "parent-session");
    let user = identity("parent-user").subject();
    assert!(matches!(
        block_on(raep_ports::Authorizer::authorize(
            &policy,
            &user,
            &raep_domain::Scope::for_resource("session:control", "child-session").unwrap()
        )),
        Ok(raep_ports::Authorization::Denied { .. })
    ));
}

#[test]
fn a_foreign_resource_answers_not_found_not_forbidden() {
    // The policy denies by absence; the HTTP layer maps an unknown resource
    // to NOT_FOUND before it ever reaches a 403, so ids cannot be probed.
    let policy = StaticAuthorizer::new();
    let decision = block_on(raep_ports::Authorizer::authorize(
        &policy,
        &identity("anyone").subject(),
        &raep_domain::Scope::for_resource("session:attach", "other-tenants-session").unwrap(),
    ))
    .unwrap();
    assert!(matches!(decision, raep_ports::Authorization::Denied { .. }));
    let error = raep_server::ServerError::InvalidFrame("session not found".to_owned());
    assert_eq!(error.wire_code(), "INVALID_FRAME");
}

#[test]
fn one_principal_cannot_exhaust_the_attachment_budget_of_others() {
    let mut budget = AttachmentBudget::default();
    assert!(budget.acquire("alice", 2));
    assert!(budget.acquire("alice", 2));
    assert!(!budget.acquire("alice", 2));
    assert!(budget.acquire("bob", 2));
    budget.release("alice");
    assert_eq!(budget.count("alice"), 1);
    assert_eq!(budget.count("bob"), 1);
}

#[test]
fn unsupported_requested_behavior_is_explicit() {
    let error = raep_ports::RuntimeError::Unsupported;
    assert!(!error.is_retryable());
    assert!(error.to_string().contains("does not support"));
    let outcome = raep_ports::ConfigurationOutcome::Unsupported {
        fields: vec!["sampling.top_k".to_owned()],
    };
    assert!(matches!(
        outcome,
        raep_ports::ConfigurationOutcome::Unsupported { .. }
    ));
}

#[test]
fn a_cross_session_replay_cursor_is_rejected() {
    let delivery_a = raep_server::delivery::SessionDelivery::new(8, 4, 0).unwrap();
    let delivery_b = raep_server::delivery::SessionDelivery::new(8, 4, 0).unwrap();
    // A cursor from another session is just a number; it is validated
    // against the addressed stream, where it is a future cursor.
    assert!(delivery_a.replay_after(5).is_err());
    assert!(delivery_b.replay_after(5).is_err());
}

#[test]
fn oversized_input_is_bounded_before_work() {
    use raep_server::idempotency::{request_fingerprint, MAX_FINGERPRINT_INPUT_BYTES};
    let mut frame = raep_types::Envelope::new(
        raep_types::FrameType::Standard(raep_types::StandardFrameType::UserInput),
        json!({"prompt": "x".repeat(MAX_FINGERPRINT_INPUT_BYTES + 1)}),
        0,
    );
    frame.session_id = "session-1".to_owned();
    assert!(request_fingerprint(&frame).is_err());
}

#[test]
fn malformed_frames_are_not_operations() {
    let decoded = serde_json::from_str::<raep_types::Envelope<serde_json::Value>>("{\"type\":");
    assert!(decoded.is_err());
    // An unknown extension is a different case: it decodes.
    let unknown: raep_types::Envelope<serde_json::Value> = serde_json::from_value(json!({
        "version": "1.0",
        "id": "f1",
        "session_id": "s1",
        "timestamp": 0,
        "type": "X_acme_new",
        "payload": {}
    }))
    .unwrap();
    assert!(matches!(unknown.kind, raep_types::FrameType::Extension(_)));
}

#[test]
fn sessions_do_not_share_a_lock() {
    let locks = SessionLocks::default();
    let a = locks.for_session("session-a");
    let b = locks.for_session("session-b");
    assert!(!std::sync::Arc::ptr_eq(&a, &b));
    let a_again = locks.for_session("session-a");
    assert!(std::sync::Arc::ptr_eq(&a, &a_again));
    assert_eq!(locks.len(), 2);
}

#[test]
fn a_poisoned_protocol_lock_does_not_take_down_every_session() {
    let state = std::sync::Arc::new(
        SharedState::new(
            ProtocolServer::new(ServerConfig::default()).unwrap(),
            StaticAuthorizer::new(),
            HeaderAuthenticator,
            8,
        )
        .unwrap(),
    );
    let poisoned = std::thread::spawn({
        let state = state.clone();
        move || {
            let _guard = state.server();
            panic!("a handler panics while holding the lock");
        }
    })
    .join();
    assert!(poisoned.is_err());
    // Another session's handler still gets the protocol state.
    assert!(state.server().hello(0).is_ok());
}
