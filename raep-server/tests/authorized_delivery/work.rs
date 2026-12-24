use super::{
    json, Arc, AtomicBool, AtomicUsize, CapabilitySet, Idempotency, InvocationContext,
    InvocationMode, InvocationOutcome, OperationContractId, OperationDescriptor, OperationHandler,
    OperationSpec, Ordering, ReferenceDomain, ReferenceResource, ResourceKind, ResourceRef,
    RuntimeError, RuntimeFuture, Scope, SideEffect, Value,
};

pub(super) struct Work {
    pub(super) contract: OperationContractId,
    pub(super) allowed: Arc<AtomicBool>,
    pub(super) calls: Arc<AtomicUsize>,
    pub(super) revoke_on_work: Arc<AtomicBool>,
    pub(super) available: Arc<AtomicBool>,
    pub(super) reads: Arc<AtomicUsize>,
}

impl OperationSpec<ReferenceDomain> for Work {
    type Input = Value;
    type Output = Value;
    fn descriptor(&self) -> OperationDescriptor {
        OperationDescriptor {
            id: self.contract.clone(),
            scope: Scope::Extension(self.contract.name.clone()),
            title: "Read".into(),
            description: None,
            input_schema: json!({}),
            output_schema: json!({}),
            resources: vec![ResourceKind::Session],
            requires: CapabilitySet::default(),
            side_effect: SideEffect::ReadOnly,
            mode: InvocationMode::Immediate,
            idempotency: Idempotency::RequestId,
        }
    }
}

impl OperationHandler<ReferenceDomain> for Work {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ResourceRef,
        input: Value,
    ) -> RuntimeFuture<'a, InvocationOutcome<Value>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.revoke_on_work.load(Ordering::SeqCst) {
                self.allowed.store(false, Ordering::SeqCst);
            }
            if input == json!("pending") {
                return Err(RuntimeError::ResultUnavailable {
                    state: raep_ports::RetainedResultState::Pending,
                });
            }
            if input == json!(true) {
                return Err(RuntimeError::Failed {
                    message: "private failure".into(),
                    retryable: false,
                });
            }
            Ok(InvocationOutcome::Returned(json!("private")))
        })
    }

    fn reconcile<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ResourceRef,
        _: Value,
    ) -> RuntimeFuture<'a, InvocationOutcome<Value>> {
        Box::pin(async move {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if !self.available.load(Ordering::SeqCst) {
                return Err(RuntimeError::NotFound);
            }
            Ok(InvocationOutcome::Returned(json!("private")))
        })
    }
}
