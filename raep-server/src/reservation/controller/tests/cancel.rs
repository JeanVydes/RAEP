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

#[tokio::test]
async fn submit_and_close_execute_admitted_deny_after_controller_loss() {
    use crate::effects::{execute_admitted, EffectFailure};
    use crate::operations::OperationRegistry;
    use crate::runtime::RuntimeBinding;
    use raep_ports::{
        AgentDiscovery, ExecutionObservationPort, InteractionAccess, ResourceAccess, SessionAccess,
    };
    use raep_reference::{CloseRequest, Request, SubmitRequest};
    use raep_types::{Event, ResourceResult};

    struct CountHost(AtomicUsize);

    impl AgentDiscovery<ReferenceDomain> for CountHost {
        fn discover<'a>(
            &'a self,
            _: &'a Principal,
        ) -> RuntimeFuture<'a, Vec<raep_types::DomainAgentDescriptor<ReferenceDomain>>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }
    impl SessionAccess<ReferenceDomain> for CountHost {
        fn create<'a>(
            &'a self,
            _: &'a InvocationContext<ReferenceResource>,
            _: &'a <ReferenceDomain as Domain>::SessionTarget,
        ) -> RuntimeFuture<'a, SessionId> {
            Box::pin(async { Err(RuntimeError::Unsupported) })
        }
        fn exists<'a>(&'a self, _: &'a Principal, _: &'a SessionId) -> RuntimeFuture<'a, bool> {
            Box::pin(async { Ok(true) })
        }
        fn close<'a>(
            &'a self,
            _: &'a InvocationContext<ReferenceResource>,
            _: &'a SessionId,
        ) -> RuntimeFuture<'a, ()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }
    impl ExecutionControl<ReferenceDomain> for CountHost {
        fn submit<'a>(
            &'a self,
            _: &'a InvocationContext<ReferenceResource>,
            _: &'a SessionId,
            _: Message,
        ) -> RuntimeFuture<'a, ExecutionId> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(ExecutionId::generate()) })
        }
        fn cancel<'a>(
            &'a self,
            _: &'a InvocationContext<ReferenceResource>,
            _: &'a ExecutionId,
        ) -> RuntimeFuture<'a, ()> {
            Box::pin(async { Ok(()) })
        }
    }
    impl ExecutionObservationPort<ReferenceDomain> for CountHost {
        fn next<'a>(
            &'a self,
            _: &'a ExecutionId,
            _: Option<&'a raep_ports::ObservationCursor>,
        ) -> RuntimeFuture<'a, Option<(raep_ports::ObservationCursor, Event<ReferenceDomain>)>>
        {
            Box::pin(async { Ok(None) })
        }
    }
    impl InteractionAccess<ReferenceDomain> for CountHost {
        fn respond<'a>(
            &'a self,
            _: &'a InvocationContext<ReferenceResource>,
            _: &'a SessionId,
            _: &'a InteractionId,
            _: InteractionAnswer,
        ) -> RuntimeFuture<'a, ()> {
            Box::pin(async { Err(RuntimeError::Unsupported) })
        }
    }
    impl ResourceAccess<ReferenceDomain> for CountHost {
        fn belongs_to<'a>(
            &'a self,
            _: &'a Principal,
            _: &'a SessionId,
            _: &'a ResourceRef,
        ) -> RuntimeFuture<'a, bool> {
            Box::pin(async { Ok(false) })
        }
        fn resolve<'a>(
            &'a self,
            _: &'a Principal,
            _: &'a ResourceRef,
        ) -> RuntimeFuture<'a, ResourceResult<ReferenceDomain>> {
            Box::pin(async { Err(RuntimeError::NotFound) })
        }
    }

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
        let host = Arc::new(CountHost(AtomicUsize::new(0)));
        let binding = RuntimeBinding::new(
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            OperationRegistry::new(4, 1024, 1024),
        );
        let ctx = f.context();
        revoke(&f);
        let submit = Request::Submit(SubmitRequest {
            attachment: f.id.clone(),
            invocation: InvocationId::generate(),
            message: Message {
                id: raep_reference::MessageId::generate(),
                content: raep_reference::Content::new(vec![raep_reference::ContentPart::Text(
                    "fenced".into(),
                )])
                .unwrap(),
            },
        });
        let r1 = execute_admitted(&binding, &ctx, f.session.id(), submit, || f.window()).await;
        assert!(matches!(r1, Err(EffectFailure::Rejected(_))));
        let close = Request::Close(CloseRequest {
            attachment: f.id.clone(),
            invocation: InvocationId::generate(),
        });
        let r2 = execute_admitted(&binding, &ctx, f.session.id(), close, || f.window()).await;
        assert!(matches!(r2, Err(EffectFailure::Rejected(_))));
        assert_eq!(host.0.load(Ordering::SeqCst), 0);
    }
}
