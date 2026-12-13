//! Checks authentication and stream ownership across distinct HTTP requests.
mod support;
use axum::{
    body::Body,
    http::{Request as HttpRequest, StatusCode},
};
use raep_types::*;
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
        let request = HttpRequest::get(format!("/raep/v2/sessions/{session}/events"))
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
            HttpRequest::post("/raep/v2/commands").header("authorization", "Bearer alice");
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
        let close = HttpRequest::delete("/raep/v2/connection")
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
