#![cfg(test)]
//! Integration tests for opt-in browser session cookie authentication.
#[allow(dead_code)] // Shared integration test support helpers used by sibling test targets.
mod support;

use axum::{
    body::{to_bytes, Body},
    http::{header::SET_COOKIE, Request as HttpRequest, StatusCode},
    Router,
};
use futures_util::{SinkExt, StreamExt};
use raep_http::{auth::AllowAll, router, CookieSecurity, CookieSessionPolicy, DEFAULT_COOKIE_NAME};
use raep_reference::{
    ClientId, Control, Domain, Envelope, Frame, FrameId, Negotiate, ReferenceDomain,
};
use raep_server::ServerConfig;
use std::{future::IntoFuture, num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
};
use tower::ServiceExt;

const ORIGIN: &str = "https://app.example";

fn cookie_app(security: CookieSecurity, max_sessions: usize) -> Router {
    let policy = CookieSessionPolicy::new(
        DEFAULT_COOKIE_NAME,
        [ORIGIN.to_owned()],
        security,
        NonZeroUsize::new(max_sessions).unwrap(),
        Duration::from_secs(60),
    )
    .unwrap();
    let (state, _) = support::configured(AllowAll, ServerConfig::default());
    let state = Arc::try_unwrap(state)
        .ok()
        .unwrap()
        .with_cookie_sessions(policy);
    router(Arc::new(state))
}

async fn mint_cookie(
    app: &Router,
    bearer: &str,
    origin: Option<&str>,
) -> (StatusCode, String, String) {
    let mut req =
        HttpRequest::post("/raep/v3/session").header("authorization", format!("Bearer {bearer}"));
    if let Some(origin) = origin {
        req = req.header("origin", origin);
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let set_cookie = resp
        .headers()
        .get(SET_COOKIE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let body = to_bytes(resp.into_body(), 4096).await.unwrap();
    (
        status,
        set_cookie,
        String::from_utf8_lossy(&body).into_owned(),
    )
}

fn cookie_pair(set_cookie: &str) -> String {
    set_cookie.split(';').next().unwrap_or("").to_owned()
}

#[test]
fn policy_rejects_wildcard_empty_and_malformed_inputs() {
    let cap = NonZeroUsize::MIN;
    let ttl = Duration::from_secs(30);
    assert!(CookieSessionPolicy::new(
        "bad;name",
        [ORIGIN.into()],
        CookieSecurity::Secure,
        cap,
        ttl
    )
    .is_err());
    assert!(
        CookieSessionPolicy::new(DEFAULT_COOKIE_NAME, [], CookieSecurity::Secure, cap, ttl)
            .is_err()
    );
    assert!(CookieSessionPolicy::new(
        DEFAULT_COOKIE_NAME,
        ["*".into()],
        CookieSecurity::Secure,
        cap,
        ttl
    )
    .is_err());
    assert!(CookieSessionPolicy::new(
        DEFAULT_COOKIE_NAME,
        ["https://app.example/".into()],
        CookieSecurity::Secure,
        cap,
        ttl
    )
    .is_err());
    assert!(CookieSessionPolicy::new(
        DEFAULT_COOKIE_NAME,
        ["ftp://app.example".into()],
        CookieSecurity::Secure,
        cap,
        ttl
    )
    .is_err());
    assert!(CookieSessionPolicy::new(
        DEFAULT_COOKIE_NAME,
        [ORIGIN.into()],
        CookieSecurity::Secure,
        cap,
        Duration::from_millis(500)
    )
    .is_err());
}

#[tokio::test]
async fn session_routes_are_absent_when_cookie_auth_is_not_configured() {
    let (app, _) = support::deployment();
    let (status, _, _) = mint_cookie(&app, "alice", Some(ORIGIN)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn mint_requires_bearer_valid_origin_sets_strict_flags_and_enforces_capacity() {
    let app = cookie_app(CookieSecurity::Secure, 1);

    assert_eq!(
        mint_cookie(&app, "invalid", Some(ORIGIN)).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        mint_cookie(&app, "alice", Some("https://evil.example"))
            .await
            .0,
        StatusCode::FORBIDDEN
    );

    let (status, set_cookie, body) = mint_cookie(&app, "alice", Some(ORIGIN)).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(set_cookie.contains("HttpOnly"));
    assert!(set_cookie.contains("SameSite=Strict"));
    assert!(set_cookie.contains("Path=/raep/v3"));
    assert!(set_cookie.contains("; Secure"));
    let pair = cookie_pair(&set_cookie);
    let token = pair.split_once('=').unwrap().1;
    assert!(
        !body.contains(token),
        "token must never be echoed in JSON body"
    );

    // Capacity is bounded at 1.
    assert_eq!(
        mint_cookie(&app, "bob", Some(ORIGIN)).await.0,
        StatusCode::TOO_MANY_REQUESTS
    );

    // Bearer still works without Origin.
    let bearer_info = app
        .clone()
        .oneshot(
            HttpRequest::get("/raep/v3/info")
                .header("authorization", "Bearer alice")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bearer_info.status(), StatusCode::OK);
}

async fn get_info(app: &Router, cookie: Option<&str>, origin: Option<&str>) -> StatusCode {
    let mut req = HttpRequest::get("/raep/v3/info");
    if let Some(c) = cookie {
        req = req.header("cookie", c);
    }
    if let Some(o) = origin {
        req = req.header("origin", o);
    }
    app.clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn cookie_auth_enforces_origin_rejects_duplicates_and_revokes_live_websocket() {
    let app = cookie_app(CookieSecurity::LoopbackHttp, 4);
    let (status, set_cookie, _) = mint_cookie(&app, "alice", Some(ORIGIN)).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(!set_cookie.contains("; Secure"));
    let pair = cookie_pair(&set_cookie);

    assert_eq!(
        get_info(&app, Some(&pair), None).await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        get_info(&app, Some(&pair), Some("https://evil.example")).await,
        StatusCode::FORBIDDEN
    );
    let dup = format!("{pair}; {pair}");
    assert_eq!(
        get_info(&app, Some(&dup), Some(ORIGIN)).await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        get_info(&app, Some(&pair), Some(ORIGIN)).await,
        StatusCode::OK
    );

    // Real WebSocket upgrade using cookie + Origin.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app.clone()).into_future());

    let mut req = format!("ws://{addr}/raep/v3/ws")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("sec-websocket-protocol", "raep.v3".parse().unwrap());
    req.headers_mut().insert("cookie", pair.parse().unwrap());
    req.headers_mut().insert("origin", ORIGIN.parse().unwrap());
    let (mut ws, _) = connect_async(req).await.unwrap();
    let first = ws.next().await.unwrap().unwrap();
    assert!(matches!(first, Message::Text(ref t) if t.contains("hello")));

    // Complete handshake so Owner::drive runs and enforces live session revocation.
    let offer = Frame::Control(Envelope::new(
        FrameId::generate(),
        0,
        (),
        Control::Negotiate(Negotiate {
            client: ClientId::generate(),
            domain: ReferenceDomain::identity().unwrap(),
            capabilities: Vec::new(),
        }),
    ));
    ws.send(Message::Text(serde_json::to_string(&offer).unwrap().into()))
        .await
        .unwrap();
    let welcome = ws.next().await.unwrap().unwrap();
    assert!(matches!(welcome, Message::Text(ref t) if t.contains("welcome")));

    // Logout revokes the session immediately and drops the live WebSocket.
    let logout = app
        .clone()
        .oneshot(
            HttpRequest::delete("/raep/v3/session")
                .header("cookie", &pair)
                .header("origin", ORIGIN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(logout.status(), StatusCode::NO_CONTENT);
    assert!(logout
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("Max-Age=0"));

    assert_eq!(
        get_info(&app, Some(&pair), Some(ORIGIN)).await,
        StatusCode::UNAUTHORIZED
    );

    // Live WebSocket receives close frame 4001.
    let close = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(close, Message::Close(Some(ref f)) if u16::from(f.code) == 4001));
    server.abort();
}
