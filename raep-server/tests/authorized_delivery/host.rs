use super::{
    AgentDescriptor, AgentDiscovery, AgentId, AtomicUsize, Authorization, Authorizer, BoxFuture,
    Event, ExecutionControl, ExecutionId, ExecutionObservationPort, InteractionAccess,
    InteractionAnswer, InteractionId, InvocationContext, Message, Notify, ObservationCursor,
    Ordering, Principal, ReferenceDomain, ReferenceResource, ResourceAccess, ResourceRef,
    ResourceResult, RuntimeError, RuntimeFuture, ScopeCheck, SessionAccess, SessionId,
};

#[derive(Default)]
pub(super) struct Host {
    pub(super) belongs_calls: AtomicUsize,
    pub(super) entered: Notify,
    pub(super) resume: Notify,
    pub(super) calls: AtomicUsize,
}
impl Authorizer<ReferenceResource> for Host {
    type Error = std::convert::Infallible;
    fn authorize<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a ScopeCheck<ReferenceResource>,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>> {
        Box::pin(async { Ok(Authorization::Allowed) })
    }
}
impl AgentDiscovery<ReferenceDomain> for Host {
    fn discover<'a>(&'a self, _: &'a Principal) -> RuntimeFuture<'a, Vec<AgentDescriptor>> {
        Box::pin(async { Ok(vec![]) })
    }
}
impl SessionAccess<ReferenceDomain> for Host {
    fn create<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a AgentId,
    ) -> RuntimeFuture<'a, SessionId> {
        Box::pin(async { Err(RuntimeError::Unsupported) })
    }
    fn exists<'a>(&'a self, _: &'a Principal, session: &'a SessionId) -> RuntimeFuture<'a, bool> {
        Box::pin(async move { Ok(session.as_str() != "missing") })
    }
    fn close<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a SessionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}
impl ExecutionControl<ReferenceDomain> for Host {
    fn submit<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        _: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if session.as_str() == "blocked" {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            Ok(ExecutionId::generate())
        })
    }
    fn cancel<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Err(RuntimeError::Unsupported) })
    }
}
impl ExecutionObservationPort<ReferenceDomain> for Host {
    fn next<'a>(
        &'a self,
        _: &'a ExecutionId,
        _: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        Box::pin(async { Ok(None) })
    }
}
impl InteractionAccess<ReferenceDomain> for Host {
    fn respond<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a SessionId,
        _: &'a InteractionId,
        _: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Err(RuntimeError::NotFound) })
    }
}
impl ResourceAccess<ReferenceDomain> for Host {
    fn belongs_to<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a SessionId,
        _: &'a ResourceRef,
    ) -> RuntimeFuture<'a, bool> {
        self.belongs_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(false) })
    }
    fn resolve<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a ResourceRef,
    ) -> RuntimeFuture<'a, ResourceResult> {
        Box::pin(async { Err(RuntimeError::NotFound) })
    }
}
