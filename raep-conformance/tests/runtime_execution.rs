#![cfg(test)]
//! The public host boundary: lifecycle, replay, key conflict and cancellation.
//! Production request admission is exercised by the independent carrier tests.

use raep_conformance::reference_runtime::{operations, ReferenceRuntime};
use raep_core::{Fingerprint, OperationKey};
use raep_ports::{InvocationContext, ObservationCursor, RuntimeError};
use raep_server::runtime::RuntimeBinding;
use raep_types::{
    AgentId, CapabilitySet, Content, ContentPart, Event, ExecutionId, ExecutionLifecycle,
    ExecutionObservation, ExecutionOutcome, InteractionEvent, InvocationId, Message, MessageId,
    Principal, ResourceRef, SessionId, SubjectId, TenantId,
};

fn caller(action: &str, resource: ResourceRef) -> InvocationContext {
    let principal = Principal {
        subject: SubjectId::new("alice").unwrap(),
        tenant: None,
    };
    InvocationContext::new(
        OperationKey::new(principal, resource, InvocationId::new(action).unwrap()),
        Fingerprint::new([1; 32]),
        CapabilitySet::new(),
    )
}
async fn create(binding: &RuntimeBinding) -> SessionId {
    let ctx = caller("create", ResourceRef::Agent(AgentId::new("demo").unwrap()));
    let agents = binding.agents().discover(ctx.principal()).await.unwrap();
    assert_eq!(agents[0].id, AgentId::new("demo").unwrap());
    let sessions = binding.sessions();
    let session = sessions.create(&ctx, &agents[0].id).await.unwrap();
    assert_eq!(sessions.create(&ctx, &agents[0].id).await.unwrap(), session);
    assert!(sessions.exists(ctx.principal(), &session).await.unwrap());
    session
}

fn message() -> Message {
    Message {
        id: MessageId::generate(),
        content: Content::new(vec![ContentPart::Text("café".to_owned())]).unwrap(),
    }
}

async fn read(
    binding: &RuntimeBinding,
    id: &ExecutionId,
    mut after: Option<ObservationCursor>,
) -> Vec<(ObservationCursor, Event)> {
    let mut observations = Vec::new();
    while let Some((cursor, event)) = binding
        .observation()
        .next(id, after.as_ref())
        .await
        .unwrap()
    {
        assert_ne!(after.as_ref(), Some(&cursor));
        assert_eq!(event.execution(), Some(id));
        assert!(
            observations.len() < 32,
            "reference execution failed to settle or pause"
        );
        after = Some(cursor.clone());
        observations.push((cursor, event));
    }
    observations
}

#[tokio::test]
async fn input_retries_join_one_execution_without_consuming_another_observers_cursor() {
    let host = ReferenceRuntime::new();
    let binding = host.binding();
    assert_eq!(binding.capabilities(), CapabilitySet::new());
    assert!(binding.steering().is_none());
    let session = create(&binding).await;
    let input = message();
    let ctx = caller("submit", ResourceRef::Session(session.clone()));
    let first = binding
        .execution()
        .submit(&ctx, &session, input.clone())
        .await
        .unwrap();
    assert_eq!(host.submitted(&first), Some(input.clone()));
    let mut second_read = read(&binding, &first, None).await;
    let joined = binding
        .execution()
        .submit(&ctx, &session, input)
        .await
        .unwrap();
    assert_eq!(joined, first);
    assert_eq!(host.execution_count(), 1);
    assert_eq!(read(&binding, &joined, None).await, second_read);
    let resume = second_read.remove(0).0;
    assert_eq!(read(&binding, &joined, Some(resume)).await, second_read);
    assert_eq!(
        second_read
            .iter()
            .filter(|(_, event)| event.is_terminal())
            .count(),
        1
    );
    assert!(second_read.last().unwrap().1.is_terminal());
    let conflict = InvocationContext::new(
        ctx.key().clone(),
        Fingerprint::new([2; 32]),
        ctx.negotiated().clone(),
    );
    assert!(matches!(
        binding
            .execution()
            .submit(&conflict, &session, message())
            .await,
        Err(RuntimeError::Conflict { .. })
    ));
    assert_eq!(host.execution_count(), 1);
}

#[tokio::test]
async fn an_idle_read_is_not_settlement_and_cancel_retry_emits_one_terminal() {
    let host = ReferenceRuntime::interactive();
    let binding = host.bind_operations(operations::registry(host.clone()).unwrap());
    let session = create(&binding).await;
    let ctx = caller("submit", ResourceRef::Session(session.clone()));
    let id = binding
        .execution()
        .submit(&ctx, &session, message())
        .await
        .unwrap();
    let pending = read(&binding, &id, None).await;
    assert!(pending.iter().all(|(_, e)| !e.is_terminal()));
    assert!(
        matches!(&pending.last().unwrap().1,Event::Interaction(event) if matches!(&event.value,InteractionEvent::Opened(_)))
    );
    let checkpoint = pending.last().unwrap().0.clone();
    assert!(read(&binding, &id, Some(checkpoint.clone()))
        .await
        .is_empty());
    let closing = caller("close", ResourceRef::Session(session.clone()));
    assert!(matches!(
        binding.sessions().close(&closing, &session).await,
        Err(RuntimeError::Conflict { .. })
    ));
    let cancel = caller("cancel", ResourceRef::Execution(id.clone()));
    let foreign = InvocationContext::new(
        OperationKey::new(
            Principal {
                tenant: Some(TenantId::new("another").unwrap()),
                ..cancel.principal().clone()
            },
            cancel.key().resource().clone(),
            cancel.invocation().clone(),
        ),
        cancel.fingerprint().clone(),
        cancel.negotiated().clone(),
    );
    assert!(matches!(
        binding.execution().cancel(&foreign, &id).await,
        Err(RuntimeError::NotFound)
    ));
    binding.execution().cancel(&cancel, &id).await.unwrap();
    binding.execution().cancel(&cancel, &id).await.unwrap();
    let suffix = read(&binding, &id, Some(checkpoint)).await;
    assert_eq!(suffix.iter().filter(|(_, e)| e.is_terminal()).count(), 1);
    assert!(
        matches!(&suffix.last().unwrap().1,Event::Execution(payload) if matches!(&payload.observation,ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled{outcome:ExecutionOutcome::Cancelled})))
    );
    assert!(suffix
        .iter()
        .all(|(_, e)| !matches!(e, Event::Message(_) | Event::OperationResult(_))));
    binding.sessions().close(&closing, &session).await.unwrap();
    binding.sessions().close(&closing, &session).await.unwrap();
    assert!(!binding
        .sessions()
        .exists(ctx.principal(), &session)
        .await
        .unwrap());
    assert!(matches!(
        binding.execution().submit(&ctx, &session, message()).await,
        Err(RuntimeError::NotFound)
    ));
}

#[tokio::test]
async fn concurrent_invocations_isolate_replies_expiry_and_terminal_observations() {
    use raep_types::{ApprovalDecision, InteractionAnswer};
    let host = ReferenceRuntime::interactive();
    let binding = host.binding();
    let session = create(&binding).await;
    let other = binding
        .sessions()
        .create(
            &caller(
                "create-other",
                ResourceRef::Agent(AgentId::new("demo").unwrap()),
            ),
            &AgentId::new("demo").unwrap(),
        )
        .await
        .unwrap();
    let a = caller("first", ResourceRef::Session(session.clone()));
    let b = caller("second", ResourceRef::Session(session.clone()));
    let (left, right) = tokio::join!(
        binding.execution().submit(&a, &session, message()),
        binding.execution().submit(&b, &session, message())
    );
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_ne!(left, right);
    assert_eq!(host.execution_count(), 2);
    for id in [&left, &right] {
        let target = raep_types::ResourceRef::Execution(id.clone());
        assert!(binding
            .resources()
            .belongs_to(a.principal(), &session, &target)
            .await
            .unwrap());
        assert!(!binding
            .resources()
            .belongs_to(a.principal(), &other, &target)
            .await
            .unwrap());
    }
    let left_events = read(&binding, &left, None).await;
    let right_events = read(&binding, &right, None).await;
    let interaction = left_events
        .iter()
        .find_map(|(_, e)| match e {
            Event::Interaction(item) => match &item.value {
                InteractionEvent::Opened(opened) => Some(opened.id.clone()),
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    let reply = caller("reply", ResourceRef::Session(session.clone()));
    let answer = InteractionAnswer::Approval(ApprovalDecision::Approve);
    assert!(binding
        .interactions()
        .respond(&reply, &other, &interaction, answer.clone())
        .await
        .is_err());
    assert_eq!(read(&binding, &left, None).await, left_events);
    for _ in 0..2 {
        binding
            .interactions()
            .respond(&reply, &session, &interaction, answer.clone())
            .await
            .unwrap();
    }
    assert_eq!(read(&binding, &right, None).await, right_events);
    let settled = read(&binding, &left, None).await;
    assert_eq!(settled.iter().filter(|(_, e)| e.is_terminal()).count(), 1);
    assert!(
        matches!(&settled.last().unwrap().1,Event::Execution(payload) if matches!(&payload.observation,ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled{outcome:ExecutionOutcome::Completed{..}})))
    );
    host.advance_to(60_000);
    let expired = read(
        &binding,
        &right,
        Some(right_events.last().unwrap().0.clone()),
    )
    .await;
    assert!(
        matches!(&expired[0].1,Event::Interaction(item) if matches!(&item.value,InteractionEvent::Expired(_)))
    );
    assert!(
        matches!(&expired.last().unwrap().1,Event::Execution(payload) if matches!(&payload.observation,ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled{outcome:ExecutionOutcome::Cancelled})))
    );
    assert_eq!(read(&binding, &left, None).await, settled);
}

#[test]
fn discovery_and_negotiated_extension_mechanisms_are_distinct() {
    let host = ReferenceRuntime::new();
    let mut ops = operations::registry(host.clone()).unwrap();
    let exact = ops.descriptors().next().unwrap().id.clone();
    let other = raep_types::OperationContractId {
        name: exact.name.clone(),
        version: raep_types::ContractVersion::new("unknown").unwrap(),
    };
    assert!(ops.offer_extension(&other).is_err());
    assert!(ops.offer_extension(&exact).unwrap());
    assert!(!ops.offer_extension(&exact).unwrap());
    let binding = host.bind_operations(ops);
    let caps = binding.capabilities();
    assert!(caps.contains_extension(&exact.name));
    assert!(binding.operations().get(&other).is_none());
    assert_eq!(caps.advertised().len(), 1);
    assert_eq!(binding.operations().descriptors().count(), 2);
}

#[test]
fn host_extension_content_offers_without_an_operation_contract() {
    let host = ReferenceRuntime::new();
    let ops = operations::registry(host.clone()).unwrap();
    let before = ops.descriptors().count();
    let name = raep_types::ExtensionName::new("north.inference").unwrap();
    let binding = host
        .bind_operations(ops)
        .with_extension_offer(name.clone())
        .with_extension_offer(name.clone());
    let caps = binding.capabilities();
    assert!(caps.contains_extension(&name));
    assert_eq!(
        caps.advertised()
            .iter()
            .filter(|c| matches!(c, raep_types::AdvertisedCapability::Extension(n) if n == &name))
            .count(),
        1
    );
    // Offering content support invents no invocable contract in discovery.
    assert_eq!(binding.operations().descriptors().count(), before);
}
