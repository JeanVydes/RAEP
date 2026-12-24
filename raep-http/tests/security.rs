#![cfg(test)]
//! Checks authentication and stream ownership across distinct HTTP requests.
mod support;
use axum::{
    body::Body,
    http::{Request as HttpRequest, StatusCode},
};
use raep_reference::*;
use std::sync::atomic::Ordering;
use support::*;
use tower::ServiceExt;

#[tokio::test]
async fn bearer_identity_is_reverified_for_every_request() {
    let (app, host) = deployment();
    let conn = negotiate(&app).await;
    let binding = attach(&app, &conn, AttachAccess::AcquireController).await;
    for token in ["bob", "expired", "invalid"] {
        let (status, _) = post(&app, token, Some(&conn), submit(&binding.attachment)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(host.count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_connection_and_observer_id_are_not_controller_authority() {
    let (app, host) = deployment();
    let conn = negotiate(&app).await;
    let observer = attach(&app, &conn, AttachAccess::Observe).await;
    let (status, _) = post(&app, "alice", Some(&conn), submit(&observer.attachment)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let second = negotiate(&app).await;
    let ctrl = attach(&app, &second, AttachAccess::AcquireController).await;
    let (status, _) = post(&app, "alice", Some(&conn), submit(&ctrl.attachment)).await;
    assert!(status.is_client_error());
    assert_eq!(host.count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn event_route_requires_exact_session_and_rejects_unemitted_offsets() {
    let (app, _) = deployment();
    let conn = negotiate(&app).await;
    let observer = attach(&app, &conn, AttachAccess::Observe).await;
    for (session, cursor) in [("s2", "1"), ("s1", "1"), ("s1", "0"), ("s1", "abc")] {
        let request = HttpRequest::get(format!("/raep/v3/sessions/{session}/events"))
            .header("authorization", "Bearer alice")
            .header("x-raep-connection-id", conn.as_str())
            .header("x-raep-attachment-id", observer.attachment.as_str())
            .header("last-event-id", cursor)
            .body(Body::empty())
            .unwrap();
        let status = app.clone().oneshot(request).await.unwrap().status();
        assert!(status.is_client_error(), "{status}");
    }
}

#[tokio::test]
async fn duplicate_headers_bad_json_and_oversized_bodies_never_reach_runtime() {
    let (app, host) = deployment();
    for (body, duplicate) in [
        (vec![0; 1024 * 1024 + 1], false),
        (b"not JSON".to_vec(), false),
        (b"{}".to_vec(), true),
    ] {
        let mut req =
            HttpRequest::post("/raep/v3/commands").header("authorization", "Bearer alice");
        if duplicate {
            req = req.header("authorization", "Bearer bob")
        }
        let status = app
            .clone()
            .oneshot(req.body(Body::from(body)).unwrap())
            .await
            .unwrap()
            .status();
        assert!(status.is_client_error());
    }
    assert_eq!(host.count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn http_release_is_authenticated_scoped_and_revokes_the_old_attachment() {
    let (app, host) = deployment();
    let conn = negotiate(&app).await;
    let binding = attach(&app, &conn, AttachAccess::AcquireController).await;
    for (token, status) in [
        ("bob", StatusCode::UNAUTHORIZED),
        ("alice", StatusCode::NO_CONTENT),
    ] {
        let close = HttpRequest::delete("/raep/v3/connection")
            .header("authorization", format!("Bearer {token}"))
            .header("x-raep-connection-id", conn.as_str())
            .body(Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(close).await.unwrap().status(), status);
    }
    assert_eq!(
        post(&app, "alice", Some(&conn), submit(&binding.attachment))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let next = negotiate(&app).await;
    let current = attach(&app, &next, AttachAccess::AcquireController).await;
    assert_ne!(current.attachment, binding.attachment);
    assert_eq!(host.count.load(Ordering::SeqCst), 0);
}

struct SlowInteraction;
impl raep_ports::Authorizer<ReferenceResource> for SlowInteraction {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        _: &'a Principal,
        check: &'a raep_ports::ScopeCheck<ReferenceResource>,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        Box::pin(async move {
            if check.scope == Scope::Standard(StandardScope::Interact) {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
            Ok(raep_ports::Authorization::Allowed)
        })
    }
}

#[tokio::test]
async fn post_deadline_applies_before_reserving_but_does_not_shorten_the_connection() {
    let (app, host) = deployment_with(SlowInteraction);
    let conn = negotiate(&app).await;
    let binding = attach(&app, &conn, AttachAccess::AcquireController).await;
    let frame = submit(&binding.attachment);
    let (status, response) = post(&app, "short", Some(&conn), frame.clone()).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let Some(Frame::Response(answer)) = response else {
        panic!("missing refusal")
    };
    assert_eq!(&answer.header.metadata.request, frame.id());
    assert_eq!(host.count.load(Ordering::SeqCst), 0);
    assert_eq!(
        post(&app, "renewed", Some(&conn), frame).await.0,
        StatusCode::OK
    );
    assert_eq!(host.count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn expired_post_or_detached_reader_cannot_receive_a_slow_projection() {
    use std::time::Duration;
    let (app, host) = deployment();
    let conn = negotiate(&app).await;
    let binding = attach(&app, &conn, AttachAccess::Observe).await;
    let frame = request(Request::Resource(ResourceRequest {
        attachment: binding.attachment.clone(),
        resource: ResourceRef::Session(binding.session),
    }));
    for (token, expected) in [
        ("short", StatusCode::UNAUTHORIZED),
        ("alice", StatusCode::FORBIDDEN),
    ] {
        let client = app.clone();
        let context = conn.clone();
        let query = frame.clone();
        let read = tokio::spawn(async move { post(&client, token, Some(&context), query).await });
        tokio::time::timeout(Duration::from_secs(3), host.read_started.notified())
            .await
            .unwrap();
        if token == "short" {
            tokio::time::sleep(Duration::from_millis(300)).await;
        } else {
            let detach = request(Request::Detach(DetachRequest {
                attachment: binding.attachment.clone(),
            }));
            assert_eq!(
                post(&app, token, Some(&conn), detach).await.0,
                StatusCode::OK
            );
        }
        host.release_read.notify_one();
        let (status, response) = read.await.unwrap();
        assert_eq!(status, expected);
        let Some(Frame::Response(answer)) = response else {
            panic!("missing refusal")
        };
        assert_eq!(&answer.header.metadata.request, frame.id());
        assert!(matches!(answer.message, Response::Rejected(_)));
    }
}

#[tokio::test]
async fn lost_http_welcome_without_credential_expiry_is_reclaimed_on_negotiation() {
    use raep_http::{auth::AllowAll, router};
    use raep_ports::Authentication;
    use raep_server::{ConnectionError, ServerConfig};
    use std::time::{SystemTime, UNIX_EPOCH};

    let mut config = ServerConfig::default();
    config.connection.connections = std::num::NonZeroUsize::MIN;
    let (state, _) = configured(AllowAll, config);
    let app = router(state.clone());
    let offer = || Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: vec![],
    };
    let negotiation = Frame::Control(Envelope::new(
        FrameId::generate(),
        0,
        (),
        Control::Negotiate(offer()),
    ));
    let request = HttpRequest::post("/raep/v3/commands")
        .header("authorization", "Bearer alice")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&negotiation).unwrap()))
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drop(response); // Nobody reads the body or learns the ConnectionId.

    // Advance only the server's explicit logical negotiation clock.
    let now = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let attempt = |time| {
        state.server().negotiate(
            Authentication {
                principal: Principal {
                    subject: SubjectId::new("bob").unwrap(),
                    tenant: None,
                },
                expires_at_millis: None,
            },
            offer(),
            time,
        )
    };
    assert_eq!(attempt(now).unwrap_err(), ConnectionError::Capacity);
    assert!(attempt(now.checked_add(30_000).unwrap()).is_ok());
}
