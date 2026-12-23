//! Accept into an execution-specific host inbox, without claiming consumption.
use super::*;
use raep_ports::Steering;
use std::sync::Mutex;

#[derive(Default)]
struct Inbox(Mutex<Vec<SteerRequest>>);
impl Steering<ReferenceDomain> for Inbox {
    fn steer<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        request: &'a SteerRequest,
    ) -> RuntimeFuture<'a, SteeringUpdate> {
        Box::pin(async move {
            assert!(ctx.negotiated().contains(StandardCapability::Steering));
            assert_eq!(ctx.invocation(), &request.invocation);
            assert_eq!(
                ctx.key().resource(),
                &ResourceRef::Execution(request.execution.clone())
            );
            self.0.lock().unwrap().push(request.clone());
            Ok(SteeringUpdate {
                execution: request.execution.clone(),
                invocation: request.invocation.clone(),
                state: SteeringState::Accepted,
            })
        })
    }
}

#[tokio::test]
async fn steering_needs_installation_negotiation_and_execution_specific_authority() {
    for (installed, offered) in [(false, true), (true, false), (true, true)] {
        let inbox = Arc::new(Inbox::default());
        let host = ReferenceRuntime::interactive();
        host.advance_to(peer::now());
        let mut runtime = host.binding();
        if installed {
            runtime = runtime.with_steering(inbox.clone());
        }
        let mut offer = CapabilitySet::new();
        if offered {
            offer.insert(StandardCapability::Steering);
        }
        let (mut peer, binding) = Peer::attach(runtime, offer).await;
        assert_eq!(
            peer.connection
                .capabilities()
                .contains(StandardCapability::Steering),
            installed && offered
        );
        grant(&mut peer, &binding);
        let submitted = peer
            .send(Request::Submit(SubmitRequest {
                attachment: binding.attachment.clone(),
                invocation: InvocationId::generate(),
                message: Message {
                    id: MessageId::generate(),
                    content: Content::new(vec![ContentPart::Text("hello".into())]).unwrap(),
                },
            }))
            .await;
        let Response::Accepted(ExecutionAccepted { execution }) = submitted else {
            panic!("submit: {submitted:?}")
        };
        let input = SteerRequest {
            attachment: binding.attachment,
            invocation: InvocationId::generate(),
            execution: execution.clone(),
            content: Content::new(vec![ContentPart::Text("change direction".into())]).unwrap(),
        };
        let request = Request::Steer(input.clone());
        let denied = peer.send(request.clone()).await;
        let reason = if installed && offered {
            StandardErrorCode::Forbidden
        } else {
            StandardErrorCode::CapabilityRequired
        };
        assert!(
            matches!(&denied, Response::Rejected(e) if e.code == ErrorCode::Standard(reason)),
            "{denied:?}"
        );
        assert!(inbox.0.lock().unwrap().is_empty());
        if !(installed && offered) {
            continue;
        }
        peer.grant(
            StandardScope::Control,
            ResourceRef::Execution(execution.clone()),
        );
        let expected = Response::Steered(SteeringUpdate {
            execution,
            invocation: input.invocation.clone(),
            state: SteeringState::Accepted,
        });
        assert_eq!(peer.send(request.clone()).await, expected);
        assert_eq!(peer.send(request).await, expected);
        assert_eq!(*inbox.0.lock().unwrap(), vec![input]);
    }
}
