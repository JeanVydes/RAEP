use super::*;
fn invocation(input: serde_json::Value, version: &str) -> OperationReceipt<ReferenceDomain> {
    let resource = ResourceRef::Session(SessionId::new("demo").unwrap());
    let invocation = InvocationId::new("key").unwrap();
    let contract = OperationContractId {
        name: ExtensionName::new("example.lookup").unwrap(),
        version: ContractVersion::new(version).unwrap(),
    };
    let request = Request::Invoke(InvokeRequest {
        attachment: AttachmentId::generate(),
        invocation: invocation.clone(),
        resource: resource.clone(),
        contract,
        input,
    });
    OperationReceipt::new(
        &request,
        OperationKey::new(principal(), resource, invocation),
    )
    .unwrap()
}

#[test]
fn stable_invocation_replays_over_a_new_attachment_but_changed_semantics_conflict() {
    let mut admission = AdmissionPipeline::new(3).unwrap();
    let first = invocation(json!({"b":"x\u{0}y","a":true}), "1");
    let retry = invocation(json!({"a":true,"b":"x\u{0}y"}), "1");
    assert_eq!(first, retry);
    let Decision::Execute(_, reservation) = admission.admit(first).unwrap() else {
        panic!("must admit")
    };
    assert_eq!(admission.admit(retry.clone()).unwrap(), Decision::Duplicate);
    let result = Response::Invoked(InvocationOutcome::Returned(json!("result")));
    admission.settle(&reservation, result.clone(), 123).unwrap();
    assert!(
        matches!(admission.admit(retry).unwrap(),Decision::Replay{outcome,..} if *outcome==result)
    );
    for changed in [
        invocation(json!({"a":true,"b":"xy"}), "1"),
        invocation(json!({"a":true,"b":"x\u{0}y"}), "2"),
    ] {
        assert!(matches!(
            admission.admit(changed),
            Err(ServerError::IdempotencyConflict)
        ));
    }
}
