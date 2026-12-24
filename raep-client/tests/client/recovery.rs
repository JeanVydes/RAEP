//! Transport loss, idempotency and explicit reconnect.
use super::*;

pub(super) fn cancel_poll(future: impl Future) {
    let mut future = std::pin::pin!(future);
    assert!(future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
}

#[test]
fn failed_and_cancelled_writes_release_live_correlation_without_losing_ambiguity() {
    for stalled in [false, true] {
        let fault = if stalled { Fault::Stall } else { Fault::Write };
        let (mut c, s) = connected(2);
        let req = discover();
        let id = req.header.id.clone();
        *s.fault.lock().unwrap() = Some(fault);
        if stalled {
            cancel_poll(c.send(req));
        } else {
            assert!(matches!(run(c.send(req)), Err(SendError::Carrier(_))));
        }
        assert_eq!(c.pending(), 0);
        assert!(matches!(
            run(c.send(discover())),
            Err(SendError::Client(ClientError::NotConnected))
        ));
        let unanswered = c.take_unresolved_requests();
        assert!(matches!(unanswered.as_slice(),[only] if only.id()==&id));
        assert!(c.take_unresolved_requests().is_empty());
    }
}

#[test]
fn interrupted_shutdown_can_only_be_retried_not_reopened() {
    let (mut c, s) = connected(2);
    *s.fault.lock().unwrap() = Some(Fault::Close);
    cancel_poll(c.shutdown());
    assert!(!c.is_shutdown());
    assert!(matches!(
        run(c.reconnect(Script::ready(), attach(), 2)),
        Err(ReconnectError::Client(ClientError::Shutdown))
    ));
    run(c.shutdown()).unwrap();
    run(c.shutdown()).unwrap();
    assert!(c.is_shutdown());
    assert!(matches!(
        run(c.receive()),
        Err(NextError::Client(ClientError::Shutdown))
    ));
    assert!(matches!(
        run(c.send(discover())),
        Err(SendError::Client(ClientError::Shutdown))
    ));
}

#[test]
fn reattach_restores_only_confirmed_progress_and_never_sends_an_old_request() {
    let (mut c, s) = connected(4);
    let pending = run(c.send(discover())).unwrap();
    s.push(event(1).into());
    s.push(event(2).into());
    let confirmed = run(c.receive()).unwrap().unwrap();
    c.confirm_processed(&confirmed).unwrap();
    let old = run(c.receive()).unwrap().unwrap();
    assert!(run(c.receive()).unwrap().is_none());
    let next = Script::ready();
    let id = run(c.reconnect(next.clone(), attach(), 2)).unwrap();
    assert_eq!(next.outbound.lock().unwrap().len(), 2);
    let Frame::Request(Envelope {
        message: Request::Attach(sent),
        ..
    }) = next.last()
    else {
        panic!("attach expected")
    };
    assert_eq!(sent.after.as_ref().unwrap().sequence.get(), 1);
    next.answer(id, Response::Attached(binding()));
    run(c.receive()).unwrap().unwrap();
    assert_eq!(
        c.confirm_processed(&old),
        Err(ClientError::NotPendingConfirmation)
    );
    let unresolved = c.take_unresolved_requests();
    assert!(matches!(unresolved.as_slice(),[only] if only.id()==&pending));
    next.push(old.frame);
    assert_eq!(
        run(c.receive()).unwrap().unwrap().delivery,
        Delivery::Deliver { sequence: 2 }
    );
}

fn contract(guarantee: Idempotency) -> OperationDescriptor {
    let name = ExtensionName::new("demo.op").unwrap();
    OperationDescriptor {
        id: OperationContractId {
            name: name.clone(),
            version: ContractVersion::new("1").unwrap(),
        },
        scope: Scope::Extension(name),
        title: "Example".into(),
        description: None,
        input_schema: serde_json::json!({}),
        output_schema: serde_json::json!({}),
        resources: vec![ResourceKind::Session],
        requires: CapabilitySet::new(),
        side_effect: SideEffect::Mutating,
        mode: InvocationMode::Immediate,
        idempotency: guarantee,
    }
}
fn discover_op(
    c: &mut Client<ReferenceDomain, Script>,
    s: &Script,
    descriptor: OperationDescriptor,
) {
    let id = run(c.send(discover())).unwrap();
    s.answer(
        id,
        Response::Discovery(DiscoveryResult {
            agents: Vec::new(),
            operations: vec![descriptor],
        }),
    );
    run(c.receive()).unwrap().unwrap();
}

#[test]
fn invocation_recovery_requires_unchanged_guarantees_and_preserves_stable_semantics() {
    for policy in [
        Idempotency::None,
        Idempotency::Natural,
        Idempotency::RequestId,
    ] {
        let (mut c, s) = connected(3);
        let descriptor = contract(policy);
        discover_op(&mut c, &s, descriptor.clone());
        let mut original = InvokeRequest {
            contract: descriptor.id.clone(),
            attachment: c.attachment().unwrap().attachment.clone(),
            invocation: InvocationId::generate(),
            resource: ResourceRef::Session(session()),
            input: serde_json::json!({"n":42}),
        };
        let prior = run(c.send(request(Request::Invoke(original.clone())))).unwrap();
        let next = Script::ready();
        let id = run(c.reconnect(next.clone(), attach(), 1)).unwrap();
        next.answer(id, Response::Attached(binding()));
        run(c.receive()).unwrap().unwrap();
        let unresolved = c.take_unresolved_requests().pop().unwrap();
        assert!(matches!(
            run(c.recover_invocation(&unresolved, 2)),
            Err(SendError::Client(ClientError::Reconcile))
        ));
        discover_op(&mut c, &next, descriptor);
        let result = run(c.recover_invocation(&unresolved, 3));
        if policy == Idempotency::None {
            assert!(matches!(
                result,
                Err(SendError::Client(ClientError::Reconcile))
            ));
        } else {
            assert_ne!(result.unwrap(), prior);
            original.attachment = c.attachment().unwrap().attachment.clone();
            assert!(
                matches!(next.last(),Frame::Request(r) if r.message==Request::Invoke(original))
            );
        }
    }
}
