//! Black-box conformance over the real carriers.
//!
//! The reference server is launched on an ephemeral port and driven exactly as
//! a client would: an actual WebSocket connection and actual HTTP requests
//! with an actual SSE stream. Nothing below reaches into server or carrier
//! internals to build an expectation; every assertion is about an observable
//! wire outcome.

use futures_util::StreamExt;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpListener;

const CREDENTIAL: &str = "alice";

#[derive(Clone)]
struct TestAuthenticator;

impl raep_ports::Authenticator for TestAuthenticator {
    type Error = raep_http::auth::AuthError;

    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            match credential {
                CREDENTIAL => Ok(raep_ports::Authentication {
                    principal: raep_ports::Principal::new("alice", None, serde_json::json!({})),
                    expires_at_millis: None,
                }),
                "expired" => Ok(raep_ports::Authentication {
                    principal: raep_ports::Principal::new("alice", None, serde_json::json!({})),
                    expires_at_millis: Some(0),
                }),
                _ => Err(raep_http::auth::AuthError::Invalid),
            }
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
struct TestAuthorizer;

impl raep_ports::Authorizer for TestAuthorizer {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        principal: &'a str,
        _scope: &'a raep_domain::Scope,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        // Only alice is granted anything; every other principal is denied.
        Box::pin(async move {
            Ok(if principal == "alice" {
                raep_ports::Authorization::Allowed
            } else {
                raep_ports::Authorization::Denied {
                    reason: "not granted".to_owned(),
                }
            })
        })
    }
}

/// Starts the reference server and returns its address.
async fn serve() -> SocketAddr {
    let reference = raep_conformance::reference_runtime::ReferenceRuntime::new();
    let created = raep_ports::SessionAccess::create(&reference, "demo", "seed", "seed-fingerprint")
        .await
        .expect("create initial reference session");
    assert_eq!(created.as_str(), "session-1");
    let runtime = raep_server::runtime::RuntimeCapabilities::<
        raep_conformance::reference_runtime::ReferenceRuntime,
        raep_conformance::reference_runtime::ReferenceRuntime,
        raep_conformance::reference_runtime::ReferenceRuntime,
        raep_server::runtime::Absent,
        raep_server::runtime::Absent,
        raep_server::runtime::Absent,
    >::shared(
        Some(reference.clone()),
        Some(reference.clone()),
        Some(reference),
        None,
        None,
        None,
        None,
    );
    let server =
        raep_server::ProtocolServer::with_runtime(raep_server::ServerConfig::default(), runtime)
            .expect("valid config");
    let state = raep_http::shared_state(server, TestAuthorizer, TestAuthenticator, 1024)
        .expect("valid state");
    let app = raep_http::router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    address
}

async fn websocket(
    address: SocketAddr,
    credential: Option<&str>,
) -> Result<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    tokio_tungstenite::tungstenite::Error,
> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut request = format!("ws://{address}/raep/v1/ws")
        .into_client_request()
        .expect("valid request");
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "raep.v1".parse().expect("header"));
    if let Some(credential) = credential {
        request.headers_mut().insert(
            "Authorization",
            format!("Bearer {credential}").parse().expect("header"),
        );
    }
    tokio_tungstenite::connect_async(request)
        .await
        .map(|(socket, _)| socket)
}

async fn next_json(
    socket: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> serde_json::Value {
    use tokio_tungstenite::tungstenite::Message;
    let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("no timeout")
        .expect("a frame")
        .expect("a valid frame");
    match message {
        Message::Text(text) => serde_json::from_str(&text).expect("a JSON envelope"),
        other => panic!("expected a text frame, got {other:?}"),
    }
}

/// Sends one envelope as a text frame.
async fn send_json(
    socket: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    value: &serde_json::Value,
) {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    socket
        .send(Message::Text(serde_json::to_string(value).unwrap().into()))
        .await
        .expect("send");
}

fn envelope(kind: &str, session: &str, id: &str, payload: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "version": "1.0",
        "id": id,
        "turn_id": format!("turn-{id}"),
        "session_id": session,
        "timestamp": 1,
        "type": kind,
        "payload": payload,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_websocket_connection_executes_real_operations() {
    let address = serve().await;
    let mut socket = websocket(address, Some(CREDENTIAL)).await.expect("connect");

    let hello = next_json(&mut socket).await;
    assert_eq!(hello["type"], "HELLO");
    assert_eq!(hello["session_id"], "");

    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-1",
            serde_json::json!({"agent_id": "demo", "mode": "controller"}),
        ),
    )
    .await;
    let attached = next_json(&mut socket).await;
    assert_eq!(attached["type"], "SESSION_ATTACHED");
    assert_eq!(attached["ref"], "attach-1");

    send_json(
        &mut socket,
        &envelope(
            "USER_INPUT",
            "session-1",
            "input-1",
            serde_json::json!({"prompt": "hello"}),
        ),
    )
    .await;
    let result = next_json(&mut socket).await;
    assert_eq!(result["type"], "OPERATION_RESULT");
    assert_eq!(result["ref"], "input-1");
    assert_eq!(result["payload"]["result"]["kind"], "user_input_accepted");

    let accepted = next_json(&mut socket).await;
    assert_eq!(accepted["type"], "USER_INPUT_ACCEPTED");
    assert_eq!(accepted["seq"], 1);
    let mut previous_sequence = 1;
    loop {
        let event = next_json(&mut socket).await;
        assert_eq!(event["type"], "EXECUTION_OBSERVATION");
        let sequence = event["seq"].as_u64().expect("sequenced observation");
        assert_eq!(sequence, previous_sequence + 1);
        previous_sequence = sequence;
        if event["payload"]["observation"]["kind"] == "delta" {
            assert_eq!(
                event["payload"]["execution_id"],
                result["payload"]["result"]["execution_id"]
            );
        }
        if event["payload"]["observation"]["kind"] == "settled" {
            assert_eq!(event["payload"]["observation"]["status"], "completed");
            break;
        }
    }

    // An unsupported standard operation is answered explicitly.
    send_json(
        &mut socket,
        &envelope("SESSION_FORK", "session-1", "fork-1", serde_json::json!({})),
    )
    .await;
    let error = next_json(&mut socket).await;
    assert_eq!(error["type"], "ERROR");
    assert_eq!(error["payload"]["code"], "UNKNOWN_TYPE");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_can_create_a_runtime_session_and_receive_its_canonical_id() {
    let address = serve().await;
    let mut socket = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    assert_eq!(next_json(&mut socket).await["type"], "HELLO");
    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "",
            "create-1",
            serde_json::json!({"agent_id": "demo", "create_if_missing": true}),
        ),
    )
    .await;
    let attached = next_json(&mut socket).await;
    assert_eq!(attached["type"], "SESSION_ATTACHED");
    assert_eq!(attached["ref"], "create-1");
    assert_eq!(attached["payload"]["created"], true);
    let session_id = attached["session_id"].as_str().expect("runtime session id");
    assert_eq!(session_id, "session-2");
    assert_eq!(attached["payload"]["mode"], "controller");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unauthenticated_or_expired_websocket_is_refused() {
    let address = serve().await;
    assert!(websocket(address, None).await.is_err());
    assert!(websocket(address, Some("expired")).await.is_err());
    assert!(websocket(address, Some("nobody")).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_commands_execute_and_their_events_reach_the_sse_stream() {
    let address = serve().await;
    let client = reqwest::Client::new();

    // Attach first so the session exists, then subscribe before commanding.
    let attach = client
        .post(format!(
            "http://{address}/raep/v1/sessions/session-1/commands"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .json(&envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-1",
            serde_json::json!({"agent_id": "demo"}),
        ))
        .send()
        .await
        .expect("attach request");
    assert_eq!(attach.status(), reqwest::StatusCode::ACCEPTED);
    let attachment: serde_json::Value = attach.json().await.expect("attachment response");
    let attachment_id = attachment["attachment_id"].as_str().expect("attachment id");
    let attachment_generation = attachment["generation"]
        .as_u64()
        .expect("attachment generation");

    let stream = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/events"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .send()
        .await
        .expect("stream request");
    assert_eq!(stream.status(), reqwest::StatusCode::OK);

    let command = client
        .post(format!(
            "http://{address}/raep/v1/sessions/session-1/commands"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("x-raep-attachment-id", attachment_id)
        .header(
            "x-raep-attachment-generation",
            attachment_generation.to_string(),
        )
        .json(&envelope(
            "USER_INPUT",
            "session-1",
            "input-1",
            serde_json::json!({"prompt": "hello"}),
        ))
        .send()
        .await
        .expect("command request");
    assert_eq!(command.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = command.json().await.expect("JSON body");
    assert_eq!(body["accepted"], true);
    assert!(body["outcome"]["result"]["sequence"].as_u64().unwrap_or(0) >= 1);

    // The sequenced event is observable on the stream. The SSE response stays
    // open, so read chunks until the expected event appears, with a deadline.
    let mut stream = stream;

    let found = tokio::time::timeout(Duration::from_secs(10), async {
        let mut collected = String::new();
        loop {
            match stream.chunk().await {
                Ok(Some(chunk)) => {
                    collected.push_str(&String::from_utf8_lossy(&chunk));
                    if collected.contains("USER_INPUT_ACCEPTED") {
                        return true;
                    }
                }
                Ok(None) | Err(_) => return false,
            }
        }
    })
    .await
    .expect("the stream produced an event before the timeout");
    assert!(found, "the accepted input was published to the stream");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_errors_are_typed_not_false_successes() {
    let address = serve().await;
    let client = reqwest::Client::new();
    let post = |body: serde_json::Value, credential: &str| {
        client
            .post(format!(
                "http://{address}/raep/v1/sessions/session-1/commands"
            ))
            .header("authorization", format!("Bearer {credential}"))
            .json(&body)
            .send()
    };

    let unauthenticated = post(
        envelope("SESSION_ATTACH", "session-1", "a", serde_json::json!({})),
        "nobody",
    )
    .await
    .expect("request");
    assert_eq!(unauthenticated.status(), reqwest::StatusCode::UNAUTHORIZED);

    let unsupported = post(
        envelope("SESSION_FORK", "session-1", "b", serde_json::json!({})),
        CREDENTIAL,
    )
    .await
    .expect("request");
    assert_eq!(
        unsupported.status(),
        reqwest::StatusCode::UNPROCESSABLE_ENTITY
    );
    let body: serde_json::Value = unsupported.json().await.expect("JSON body");
    assert_eq!(body["error"]["code"], "UNKNOWN_TYPE");

    let mismatched = post(
        envelope(
            "SESSION_ATTACH",
            "other-session",
            "c",
            serde_json::json!({}),
        ),
        CREDENTIAL,
    )
    .await
    .expect("request");
    assert_eq!(mismatched.status(), reqwest::StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_duplicate_operation_does_not_repeat_its_effect() {
    let address = serve().await;
    let client = reqwest::Client::new();
    let attach = client
        .post(format!(
            "http://{address}/raep/v1/sessions/session-1/commands"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .json(&envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-1",
            serde_json::json!({"agent_id": "demo"}),
        ))
        .send()
        .await
        .expect("attach");
    let attachment: serde_json::Value = attach.json().await.expect("attachment response");
    let attachment_id = attachment["attachment_id"].as_str().expect("attachment id");
    let attachment_generation = attachment["generation"]
        .as_u64()
        .expect("attachment generation");
    let post = |body: serde_json::Value| {
        client
            .post(format!(
                "http://{address}/raep/v1/sessions/session-1/commands"
            ))
            .header("authorization", format!("Bearer {CREDENTIAL}"))
            .header("x-raep-attachment-id", attachment_id)
            .header(
                "x-raep-attachment-generation",
                attachment_generation.to_string(),
            )
            .json(&body)
            .send()
    };

    let input = envelope(
        "USER_INPUT",
        "session-1",
        "input-1",
        serde_json::json!({"prompt": "hello"}),
    );
    let first: serde_json::Value = post(input.clone())
        .await
        .expect("first")
        .json()
        .await
        .expect("JSON");
    let second: serde_json::Value = post(input)
        .await
        .expect("second")
        .json()
        .await
        .expect("JSON");
    let first_seq = first["outcome"]["result"]["sequence"]
        .as_u64()
        .expect("a sequence");
    assert_eq!(second["accepted"], true);
    assert_eq!(
        second["outcome"]["result"]["sequence"].as_u64(),
        Some(first_seq),
        "the retry replays the original outcome instead of re-executing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_commands_reject_a_superseded_attachment_generation() {
    let address = serve().await;
    let client = reqwest::Client::new();
    let endpoint = format!("http://{address}/raep/v1/sessions/session-1/commands");
    let attach_body = envelope(
        "SESSION_ATTACH",
        "session-1",
        "attach-1",
        serde_json::json!({"agent_id": "demo", "mode": "controller"}),
    );
    let first: serde_json::Value = client
        .post(&endpoint)
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .json(&attach_body)
        .send()
        .await
        .expect("first attach")
        .json()
        .await
        .expect("first attachment response");
    let attachment_id = first["attachment_id"].as_str().expect("attachment id");
    assert_eq!(first["generation"], 1);

    let second: serde_json::Value = client
        .post(&endpoint)
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("x-raep-attachment-id", attachment_id)
        .header("x-raep-attachment-generation", "1")
        .json(&envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-reconnect",
            serde_json::json!({"agent_id": "demo", "mode": "controller"}),
        ))
        .send()
        .await
        .expect("reconnect")
        .json()
        .await
        .expect("reconnected attachment response");
    assert_eq!(second["generation"], 2);

    let input = envelope(
        "USER_INPUT",
        "session-1",
        "input-stale",
        serde_json::json!({"prompt": "must not run"}),
    );
    let stale = client
        .post(&endpoint)
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("x-raep-attachment-id", attachment_id)
        .header("x-raep-attachment-generation", "1")
        .json(&input)
        .send()
        .await
        .expect("stale command");
    assert_eq!(stale.status(), reqwest::StatusCode::FORBIDDEN);

    let current = client
        .post(&endpoint)
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("x-raep-attachment-id", attachment_id)
        .header("x-raep-attachment-generation", "2")
        .json(&input)
        .send()
        .await
        .expect("current command");
    assert_eq!(current.status(), reqwest::StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_resources_are_authorized_and_typed() {
    let address = serve().await;
    let client = reqwest::Client::new();
    // Unauthenticated resource reads are refused.
    let anonymous = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/history"
        ))
        .send()
        .await
        .expect("request");
    assert_eq!(anonymous.status(), reqwest::StatusCode::UNAUTHORIZED);

    // The reference server exposes no runtime, so history is an explicit
    // unsupported answer, never an empty page.
    let history = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/history"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .send()
        .await
        .expect("request");
    assert_eq!(history.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);
    let body: serde_json::Value = history.json().await.expect("JSON body");
    assert_eq!(body["error"]["code"], "UNKNOWN_TYPE");

    // An invalid page bound is rejected before any runtime work.
    let invalid = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/history?limit=0"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .send()
        .await
        .expect("request");
    assert_eq!(invalid.status(), reqwest::StatusCode::BAD_REQUEST);

    let configuration = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/configuration"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .send()
        .await
        .expect("request");
    assert_eq!(
        configuration.status(),
        reqwest::StatusCode::UNPROCESSABLE_ENTITY
    );
}

/// Core profile: the connection lifecycle the RFC requires.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn core_connection_lifecycle() {
    let address = serve().await;
    let mut socket = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    let hello = next_json(&mut socket).await;
    assert_eq!(hello["type"], "HELLO");
    assert_eq!(hello["session_id"], "");
    assert!(hello["payload"]["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .any(|capability| capability == "transport.ws"));

    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-1",
            serde_json::json!({"agent_id": "demo", "mode": "controller"}),
        ),
    )
    .await;
    let attached = next_json(&mut socket).await;
    assert_eq!(attached["type"], "SESSION_ATTACHED");
    assert_eq!(attached["ref"], "attach-1");
    assert!(attached["payload"]["last_seq"].is_number());

    // A second connection attaches as observer and may not control.
    let mut observer = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    let _ = next_json(&mut observer).await;
    send_json(
        &mut observer,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-observer",
            serde_json::json!({"agent_id": "demo", "mode": "observer"}),
        ),
    )
    .await;
    let observer_attached = next_json(&mut observer).await;
    assert_eq!(observer_attached["type"], "SESSION_ATTACHED");
    send_json(
        &mut observer,
        &envelope(
            "USER_INPUT",
            "session-1",
            "input-observer",
            serde_json::json!({"prompt": "should not run"}),
        ),
    )
    .await;
    let refused = next_json(&mut observer).await;
    assert_eq!(refused["type"], "ERROR");
    assert_eq!(refused["payload"]["code"], "FORBIDDEN");

    // Detach releases the attachment.
    send_json(
        &mut socket,
        &envelope(
            "SESSION_DETACH",
            "session-1",
            "detach-1",
            serde_json::json!({}),
        ),
    )
    .await;
    let detached = next_json(&mut socket).await;
    assert_eq!(detached["type"], "OPERATION_RESULT");
    assert_eq!(detached["payload"]["result"]["kind"], "session_detached");
    assert_eq!(detached["payload"]["result"]["detached"], true);
}

/// Resilient profile: ordering, replay and acknowledgement over SSE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resilient_replay_and_acknowledgement() {
    let address = serve().await;
    let client = reqwest::Client::new();
    let attach = |id: &str| {
        envelope(
            "SESSION_ATTACH",
            "session-1",
            id,
            serde_json::json!({"agent_id": "demo"}),
        )
    };
    let attach_response = client
        .post(format!(
            "http://{address}/raep/v1/sessions/session-1/commands"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .json(&attach("attach-1"))
        .send()
        .await
        .expect("attach");
    let attachment: serde_json::Value = attach_response.json().await.expect("attachment response");
    let attachment_id = attachment["attachment_id"].as_str().expect("attachment id");
    let attachment_generation = attachment["generation"]
        .as_u64()
        .expect("attachment generation");
    let post = |body: serde_json::Value| {
        client
            .post(format!(
                "http://{address}/raep/v1/sessions/session-1/commands"
            ))
            .header("authorization", format!("Bearer {CREDENTIAL}"))
            .header("x-raep-attachment-id", attachment_id)
            .header(
                "x-raep-attachment-generation",
                attachment_generation.to_string(),
            )
            .json(&body)
            .send()
    };

    // Two executed inputs produce contiguous sequences.
    for id in ["input-1", "input-2"] {
        let response = post(envelope(
            "USER_INPUT",
            "session-1",
            id,
            serde_json::json!({"prompt": "hello"}),
        ))
        .await
        .expect("input");
        assert_eq!(response.status(), reqwest::StatusCode::OK);
    }

    // A reconnecting stream with Last-Event-ID=1 replays from 2 without gaps.
    let stream = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/events"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("last-event-id", "1")
        .send()
        .await
        .expect("stream");
    assert_eq!(stream.status(), reqwest::StatusCode::OK);
    let stream_attachment_id = stream
        .headers()
        .get("x-raep-attachment-id")
        .and_then(|value| value.to_str().ok())
        .expect("SSE attachment id")
        .to_owned();
    let stream_attachment_generation = stream
        .headers()
        .get("x-raep-attachment-generation")
        .and_then(|value| value.to_str().ok())
        .expect("SSE attachment generation")
        .to_owned();
    let mut stream = stream;
    // The stream starts with HELLO; the first *sequenced* event is the replay.
    let first_sequenced = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let chunk = stream.chunk().await.expect("chunk").expect("valid chunk");
            let text = String::from_utf8_lossy(&chunk).to_string();
            if let Some(id) = text
                .lines()
                .find_map(|line| line.strip_prefix("id: "))
                .and_then(|id| id.trim().parse::<u64>().ok())
            {
                return (id, text);
            }
        }
    })
    .await
    .expect("a sequenced event before the timeout");
    // The first replayed event is the second accepted input (seq 2), never a
    // duplicate of seq 1 and never a gap.
    assert_eq!(
        first_sequenced.0, 2,
        "replay must start after Last-Event-ID: {}",
        first_sequenced.1
    );

    // A malformed Last-Event-ID is an explicit error, not a silent restart.
    let invalid = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/events"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("last-event-id", "not-a-number")
        .send()
        .await
        .expect("stream");
    assert_eq!(invalid.status(), reqwest::StatusCode::BAD_REQUEST);

    // An ACK for a sequence the stream never produced is rejected.
    let ack = client
        .post(format!(
            "http://{address}/raep/v1/sessions/session-1/commands"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("x-raep-attachment-id", stream_attachment_id)
        .header("x-raep-attachment-generation", stream_attachment_generation)
        .json(&envelope(
            "ACK",
            "session-1",
            "ack-1",
            serde_json::json!({"last_seq": 999}),
        ))
        .send()
        .await
        .expect("ack");
    assert_eq!(ack.status(), reqwest::StatusCode::BAD_REQUEST);
}
