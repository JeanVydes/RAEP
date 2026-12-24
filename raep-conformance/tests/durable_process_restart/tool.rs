//! Two abrupt exits: request delivered, then result applied by the host
//! before the protocol can persist or return a positive receipt.
use super::*;
use raep_ports::{ClientTools, InvocationContext, ObservationCursor, RuntimeError, RuntimeFuture};
use raep_reference::*;

impl Stage {
    pub(super) fn is_tool(self) -> bool {
        matches!(self, Self::ToolOpen | Self::ToolApplied | Self::ToolFinish)
    }
}

fn interaction() -> InteractionId {
    InteractionId::new("lookup-request").unwrap()
}
fn call() -> ToolCall {
    ToolCall {
        id: ToolCallId::new("lookup-call").unwrap(),
        name: ToolName::new("lookup").unwrap(),
        arguments: serde_json::json!({"term":"café"}),
    }
}
fn result() -> ToolSettlement {
    ToolSettlement {
        id: call().id,
        result: ToolResult::Success(input("found").content),
    }
}
fn challenge() -> Event {
    Event::Interaction(Observed {
        execution: execution(),
        value: InteractionEvent::Opened(InteractionOpened {
            id: interaction(),
            request: InteractionRequest::ClientTool(call()),
            expires_at_ms: i64::try_from(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis(),
            )
            .unwrap()
            .checked_add(120_000)
            .unwrap(),
        }),
    })
}
fn resolved() -> Event {
    Event::Interaction(Observed {
        execution: execution(),
        value: InteractionEvent::Resolved(interaction()),
    })
}
fn settled() -> Event {
    let settlement = result();
    Event::Tool(Observed {
        execution: execution(),
        value: ToolObservation::Settled {
            id: settlement.id,
            result: settlement.result,
        },
    })
}

impl ClientTools<ReferenceDomain> for Host {
    fn settle<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        target: &'a SessionId,
        id: &'a InteractionId,
        answer: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            self.record("received-reply");
            assert_eq!(self.stage, Stage::ToolApplied);
            assert_eq!(ctx.invocation().as_str(), "answer-once");
            assert_eq!(ctx.negotiated(), &host::initial_offer(self.stage));
            assert_eq!(target, &session());
            assert_eq!(id, &interaction());
            assert_eq!(answer, InteractionAnswer::ClientTool(result()));
            let file = fs::File::create_new(self.root.join("tool-result")).unwrap();
            serde_json::to_writer(&file, &answer).unwrap();
            file.sync_all().unwrap();
            std::process::exit(90)
        })
    }
}

pub(super) async fn next(
    host: &Host,
    after: &str,
) -> Result<Option<(ObservationCursor, Event)>, RuntimeError> {
    let (cursor, event) = match after {
        "host:running" => {
            assert_eq!(host.stage, Stage::ToolOpen);
            host.finish.notified().await;
            (
                "requested",
                Event::Tool(Observed {
                    execution: execution(),
                    value: ToolObservation::Requested(call()),
                }),
            )
        }
        "requested" => {
            assert_eq!(host.stage, Stage::ToolOpen);
            ("challenge", challenge())
        }
        "challenge" => {
            host.finish.notified().await;
            assert_eq!(host.stage, Stage::ToolFinish);
            let saved: InteractionAnswer =
                serde_json::from_slice(&fs::read(host.root.join("tool-result")).unwrap()).unwrap();
            assert_eq!(saved, InteractionAnswer::ClientTool(result()));
            ("resolved", resolved())
        }
        "resolved" => ("settled", settled()),
        "settled" => (
            "done",
            Event::Execution(ExecutionObservationPayload {
                execution_id: execution(),
                observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
                    outcome: ExecutionOutcome::Completed { stop_reason: None },
                }),
            }),
        ),
        "done" => return Ok(None),
        _ => panic!("unexpected cursor {after}"),
    };
    Ok(Some((ObservationCursor::new(cursor.to_owned())?, event)))
}

async fn answer(peer: &mut Peer, invocation: &str) -> Response {
    let req = Request::RespondInteraction(InteractionResponse {
        attachment: peer.binding.attachment.clone(),
        invocation: InvocationId::new(invocation).unwrap(),
        interaction: interaction(),
        answer: InteractionAnswer::ClientTool(result()),
    });
    let id = peer.request(req).await;
    peer.reply(&id).await
}

pub(super) async fn drive(root: &Path, host: &Host, mut peer: Peer, stage: Stage) {
    if stage == Stage::ToolOpen {
        let id = peer.submit("survive process termination").await;
        let active = peer.first_delivery(&id).await;
        assert_lifecycle(&active, ExecutionLifecycle::Active);
        host.finish.notify_one();
        let requested = peer.event(2).await;
        assert_eq!(
            requested.message,
            Event::Tool(Observed {
                execution: execution(),
                value: ToolObservation::Requested(call())
            })
        );
        let open = peer.event(3).await;
        assert!(
            matches!(&open.message,Event::Interaction(Observed{value:InteractionEvent::Opened(o),..}) if o.id==interaction() && o.request==InteractionRequest::ClientTool(call()))
        );
        save(root, "challenge", &open);
        std::process::exit(89);
    }
    assert_lifecycle(&peer.event(1).await, ExecutionLifecycle::Active);
    peer.event(2).await;
    assert_eq!(peer.event(3).await, load(root, "challenge"));
    if stage == Stage::ToolApplied {
        let receipt = answer(&mut peer, "answer-once").await;
        panic!("missed crash boundary: {receipt:?}")
    }
    for (key, code) in [
        ("answer-once", StandardErrorCode::Indeterminate),
        ("another-answer", StandardErrorCode::Conflict),
    ] {
        let reply = answer(&mut peer, key).await;
        assert!(
            matches!(&reply,Response::Rejected(e) if e.code==ErrorCode::Standard(code)),
            "unexpected reply {reply:?}"
        );
    }
    host.finish.notify_one();
    assert_eq!(peer.event(4).await.message, resolved());
    assert_eq!(peer.event(5).await.message, settled());
    let terminal = peer.event(6).await;
    assert_lifecycle(
        &terminal,
        ExecutionLifecycle::Settled {
            outcome: ExecutionOutcome::Completed { stop_reason: None },
        },
    );
    peer.ack(&terminal).await;
    peer.close().await;
}

pub(super) fn verify_disk(root: &Path, stage: Stage) {
    let (high, work) = store(root).inspect(session().as_str()).unwrap();
    assert!(work.submissions.is_empty());
    if stage == Stage::ToolFinish {
        assert_eq!(high, 6);
        assert!(work.executions.is_empty());
    } else {
        assert_eq!(high, 3);
        let [pending] = work.executions.as_slice() else {
            panic!("lost pending execution")
        };
        assert_eq!(
            pending.cursor.as_ref().map(ObservationCursor::as_str),
            Some("challenge")
        );
    }
    assert_eq!(root.join("tool-result").is_file(), stage != Stage::ToolOpen);
}
#[test]
fn client_tool_result_survives_two_process_losses_without_a_second_effect() {
    let root = std::env::temp_dir().join(format!("raep-client-tool-{}", FrameId::generate()));
    fs::create_dir(&root).unwrap();
    for stage in [Stage::ToolOpen, Stage::ToolApplied, Stage::ToolFinish] {
        run(&root, stage);
        verify_disk(&root, stage);
        if stage != Stage::ToolFinish {
            wait_for_fence(&root);
        }
    }
    for marker in ["submit-calls", "received-reply", "read-active"] {
        assert_eq!(fs::read(root.join(marker)).unwrap(), b"+");
    }
    fs::remove_dir_all(root).unwrap();
}
