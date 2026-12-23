//! Exercise the typed cancellation handoff with the existing controller window.
use super::*;
use raep_reference::Message;

struct OwnedExecution {
    id: ExecutionId,
    calls: AtomicUsize,
    entered: Notify,
    confirmed: Notify,
}

impl OwnedExecution {
    fn new() -> Self {
        Self {
            id: ExecutionId::generate(),
            calls: AtomicUsize::new(0),
            entered: Notify::new(),
            confirmed: Notify::new(),
        }
    }

    fn context(&self, f: &Fixture) -> InvocationContext<ReferenceResource> {
        let key = OperationKey::new(
            f.connection.principal().clone(),
            ResourceRef::Execution(self.id.clone()),
            InvocationId::generate(),
        );
        InvocationContext::new(key, Fingerprint::new([0; 32]), CapabilitySet::new())
    }
}

impl ExecutionControl<ReferenceDomain> for OwnedExecution {
    fn submit<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a SessionId,
        _: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async { Err(RuntimeError::Unsupported) })
    }

    fn cancel<'a>(
        &'a self,
        context: &'a InvocationContext<ReferenceResource>,
        id: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        assert_eq!(id, &self.id);
        assert_eq!(
            context.key().resource(),
            &ResourceRef::Execution(id.clone())
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        Box::pin(async {
            self.confirmed.notified().await;
            Ok(())
        })
    }
}

#[tokio::test]
async fn cancellation_handoff_requires_the_current_controller() {
    for revoke in [
        Fixture::takeover as fn(&Fixture),
        |f| {
            assert!(f
                .session
                .state()
                .attachments
                .detach_generation(&f.id, f.generation));
        },
        |f| f.registry.release_connection(f.connection.id()),
    ] {
        let f = Fixture::new();
        let target = OwnedExecution::new();
        let context = target.context(&f);
        let window = f.window();
        revoke(&f);
        target.confirmed.notify_one();
        assert!(matches!(
            window.request_cancel(&target, &context, &target.id).await,
            Err(RuntimeError::Denied { .. })
        ));
        assert_eq!(target.calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn admitted_cancellation_awaits_host_confirmation_after_takeover() {
    let f = Fixture::new();
    let target = OwnedExecution::new();
    let context = target.context(&f);
    let window = f.window();
    let lease = window.lease.clone();
    let result = window.request_cancel(&target, &context, &target.id);
    tokio::pin!(result);
    tokio::select! {
        biased;
        response = &mut result => panic!("cancellation completed before the host: {response:?}"),
        () = target.entered.notified() => ()
    };
    assert!(lease.try_admit_once().is_none());
    f.takeover();
    target.confirmed.notify_one();
    result.await.unwrap();
    assert_eq!(target.calls.load(Ordering::SeqCst), 1);
}
