//! Dispatch through the real typed registry, not a standalone lease probe.
use super::*;
use crate::operations::{OperationError, OperationRegistry};
use raep_ports::{OperationHandler, OperationSpec};
use raep_reference::{
    CapabilitySet, ContractVersion, ExtensionName, Idempotency, InvocationMode, InvocationOutcome,
    InvokeRequest, OperationContractId, OperationDescriptor, ReferenceDomain, ReferenceResource,
    ResourceKind, Scope, SideEffect,
};

struct Counter(Arc<AtomicUsize>);

impl OperationSpec<ReferenceDomain> for Counter {
    type Input = u32;
    type Output = u32;

    fn descriptor(&self) -> OperationDescriptor {
        let name = ExtensionName::new("test.increment").unwrap();
        OperationDescriptor {
            id: OperationContractId {
                name: name.clone(),
                version: ContractVersion::new("1").unwrap(),
            },
            scope: Scope::Extension(name),
            title: "Increment".into(),
            description: None,
            input_schema: serde_json::Value::Null,
            output_schema: serde_json::Value::Null,
            resources: vec![ResourceKind::Session],
            requires: CapabilitySet::new(),
            side_effect: SideEffect::Mutating,
            mode: InvocationMode::Immediate,
            idempotency: Idempotency::None,
        }
    }
}

impl OperationHandler<ReferenceDomain> for Counter {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ResourceRef,
        input: u32,
    ) -> RuntimeFuture<'a, InvocationOutcome<u32>> {
        // Even a synchronous effect at handler construction must be guarded.
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(InvocationOutcome::Returned(input)) })
    }
}

async fn dispatch(f: &Fixture, window: ControllerWindow<ReferenceDomain>, accepted: bool) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Counter(calls.clone());
    let context = f.context();
    let request = InvokeRequest {
        attachment: f.id.clone(),
        invocation: context.invocation().clone(),
        contract: counter.descriptor().id,
        resource: context.key().resource().clone(),
        input: 1.into(),
    };
    let mut registry = OperationRegistry::<ReferenceDomain>::new(1, 4096, 128);
    registry.register(counter).unwrap();
    let lease = window.lease.clone();
    let outcome = registry.invoke(&context, &request, || window).await;
    if accepted {
        assert_eq!(outcome.unwrap(), InvocationOutcome::Returned(1.into()));
        f.takeover();
    } else {
        assert!(matches!(
            outcome,
            Err(OperationError::Runtime(RuntimeError::Denied { .. }))
        ));
    }
    assert!(lease.try_admit_once().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), usize::from(accepted));
}

#[tokio::test]
async fn stale_controller_never_enters_typed_handler() {
    for change in [
        Fixture::takeover as fn(&Fixture),
        |f| {
            f.session.state().attachments.detach(&f.id).unwrap();
        },
        |f| f.registry.release_connection(f.connection.id()),
        |f| f.session.state().epoch = 1,
    ] {
        let f = Fixture::new();
        let window = f.window();
        change(&f);
        dispatch(&f, window, false).await;
    }
    let f = Fixture::new();
    dispatch(&f, f.window(), true).await;
}

#[tokio::test]
async fn new_live_fence_cannot_authorize_a_previous_reservation() {
    let f = Fixture::new();
    let owned = |token| {
        PersistenceBinding::Owned(OwnershipLease {
            resource: f.session.id().to_string(),
            owner: "host".into(),
            fencing_token: token,
            expires_at_millis: i64::MAX,
        })
    };
    f.session.state().persistence = owned(1);
    let window = ControllerWindow::new(
        &f.session,
        0,
        Some(1),
        f.connection.clone(),
        f.id.clone(),
        f.generation,
        RequestClock::new(0),
    );
    f.session.state().persistence = owned(2);
    dispatch(&f, window, false).await;
}
