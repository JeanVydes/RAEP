//! Reference-domain semantic extraction and routes.
use raep_reference::*;

#[test]
fn reference_domain_reports_all_nested_resource_references() {
    let file = ResourceRef::Domain(ReferenceResource::Message(MessageId::generate()));
    let image = MediaSource {
        resource: ResourceRef::Domain(ReferenceResource::Message(MessageId::generate())),
    };
    let content = Content::new(vec![
        ContentPart::File(file.clone()),
        ContentPart::Image(image.clone()),
    ])
    .unwrap();
    let message = Message {
        id: MessageId::generate(),
        content: content.clone(),
    };
    assert_eq!(
        <ReferenceDomain as Domain>::message_resource_references(&message),
        vec![file.clone(), image.resource.clone()]
    );
    assert_eq!(
        <ReferenceDomain as Domain>::content_resource_references(&content),
        vec![file.clone(), image.resource.clone()]
    );
    assert_eq!(
        <ReferenceDomain as Domain>::content_part_resource_references(&ContentPart::File(
            file.clone()
        )),
        vec![file.clone()]
    );
    assert_eq!(
        <ReferenceDomain as Domain>::interaction_answer_resource_references(
            &InteractionAnswer::Input(content.clone())
        ),
        vec![file.clone(), image.resource.clone()]
    );
    let tool = InteractionAnswer::ClientTool(ToolSettlement {
        id: ToolCallId::generate(),
        result: ToolResult::Success(content),
    });
    assert_eq!(
        <ReferenceDomain as Domain>::interaction_answer_resource_references(&tool),
        vec![file, image.resource]
    );
    assert!(
        <ReferenceDomain as Domain>::interaction_answer_resource_references(
            &InteractionAnswer::Approval(ApprovalDecision::Approve)
        )
        .is_empty()
    );
}

#[test]
fn reference_domain_routes_match_challenge_and_answer_vocabulary() {
    let call = ToolCall {
        id: ToolCallId::generate(),
        name: ToolName::new("lookup").unwrap(),
        arguments: serde_json::json!({}),
    };
    let request = InteractionRequest::ClientTool(call.clone());
    let answer = InteractionAnswer::ClientTool(ToolSettlement {
        id: call.id,
        result: ToolResult::Success(Content::new(vec![ContentPart::Text("ok".into())]).unwrap()),
    });
    assert_eq!(request.route(), InteractionRoute::ClientTools);
    assert_eq!(
        <ReferenceDomain as Domain>::interaction_answer_route(&answer),
        InteractionRoute::ClientTools
    );
    let approval = InteractionRequest::Approval("proceed?".into());
    assert_eq!(approval.route(), InteractionRoute::Application);
    assert_eq!(
        <ReferenceDomain as Domain>::interaction_answer_route(&InteractionAnswer::Approval(
            ApprovalDecision::Approve
        )),
        InteractionRoute::Application
    );
}
