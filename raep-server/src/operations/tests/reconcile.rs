use super::*;

struct Reconciled {
    contract: OperationDescriptor,
    calls: Arc<AtomicUsize>,
    reads: Arc<AtomicUsize>,
}
impl OperationSpec<ReferenceDomain> for Reconciled {
    type Input = Value;
    type Output = Value;
    fn descriptor(&self) -> OperationDescriptor {
        self.contract.clone()
    }
}
impl OperationHandler<ReferenceDomain> for Reconciled {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ResourceRef,
        _: Value,
    ) -> RuntimeFuture<'a, InvocationOutcome<Value>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(InvocationOutcome::Returned(json!("invoked"))) })
    }

    fn reconcile<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ResourceRef,
        _: Value,
    ) -> RuntimeFuture<'a, InvocationOutcome<Value>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(InvocationOutcome::Returned(json!("reconciled"))) })
    }
}

fn reconcile(registry: &OperationRegistry<ReferenceDomain>, version: &str) -> DispatchResult {
    let invocation = InvocationId::new("invoke").unwrap();
    let resource = ResourceRef::Session(SessionId::new("session").unwrap());
    let context = InvocationContext::<ReferenceResource>::new(
        OperationKey::new(
            Principal {
                subject: SubjectId::new("user").unwrap(),
                tenant: None,
            },
            resource.clone(),
            invocation.clone(),
        ),
        Fingerprint::new([1; 32]),
        CapabilitySet::new(),
    );
    let request = InvokeRequest {
        attachment: AttachmentId::new("client").unwrap(),
        invocation,
        contract: descriptor(version).id,
        resource,
        input: json!(null),
    };
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(registry.reconcile(&context, &request))
}

#[test]
fn reconciled_registration_requires_immediate_request_id_and_dispatches_reads() {
    let mut registry = OperationRegistry::<ReferenceDomain>::new(4, 4096, 128);
    let calls = Arc::new(AtomicUsize::new(0));
    let reads = Arc::new(AtomicUsize::new(0));
    for mutate in [
        |contract: &mut OperationDescriptor| contract.idempotency = Idempotency::Natural,
        |contract: &mut OperationDescriptor| contract.mode = InvocationMode::Asynchronous,
    ] {
        let mut contract = descriptor("1");
        mutate(&mut contract);
        assert!(matches!(
            registry.register_reconciled(Reconciled {
                contract,
                calls: calls.clone(),
                reads: reads.clone(),
            }),
            Err(OperationError::InvalidSchema)
        ));
    }
    let mut contract = descriptor("2");
    contract.idempotency = Idempotency::RequestId;
    registry
        .register_reconciled(Reconciled {
            contract: contract.clone(),
            calls: calls.clone(),
            reads: reads.clone(),
        })
        .unwrap();
    assert!(registry.reconciles(&contract.id));
    assert_eq!(
        call(&registry, "2", json!(null), &CapabilitySet::new()).unwrap(),
        InvocationOutcome::Returned(json!("invoked"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        reconcile(&registry, "2").unwrap(),
        InvocationOutcome::Returned(json!("reconciled"))
    );
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        reconcile(&registry, "2").unwrap(),
        InvocationOutcome::Returned(json!("reconciled"))
    );
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn reconciliation_is_unavailable_without_explicit_registration() {
    let mut registry = OperationRegistry::<ReferenceDomain>::new(1, 4096, 128);
    registry
        .register_dynamic(Bridge {
            contract: descriptor("1"),
            calls: Arc::default(),
            outcome: InvocationOutcome::Returned(json!(1)),
        })
        .unwrap();
    assert!(!registry.reconciles(&descriptor("1").id));
    assert!(matches!(
        reconcile(&registry, "1"),
        Err(OperationError::Runtime(
            raep_ports::RuntimeError::Unsupported
        ))
    ));
}
