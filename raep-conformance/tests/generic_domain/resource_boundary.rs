//! Presentation operation targets are bound and authorized independently.
use super::http_peer::ServicePeer;
use super::*;

struct OtherServiceTarget(OperationContractId);

impl raep_ports::Presentation<ServiceDomain> for OtherServiceTarget {
    fn view<'a>(
        &'a self,
        _principal: &'a Principal,
        resource: &'a ResourceRef<ServiceResource>,
    ) -> raep_ports::RuntimeFuture<'a, View<ServiceDomain>> {
        Box::pin(async move {
            Ok(View {
                id: ViewId::generate(),
                resource: resource.clone(),
                revision: 1,
                title: None,
                accessible_label: None,
                root: ServiceWidget::Command {
                    operation: self.0.clone(),
                    caption: "Other service".into(),
                    resource: Some(ResourceRef::Domain(ServiceResource::Service(
                        "other".into(),
                    ))),
                },
                metadata: Default::default(),
                fallback: None,
            })
        })
    }
}

#[tokio::test]
async fn presentation_operation_target_must_belong_to_the_attached_session() {
    let host = ServiceHost::new();
    let peer = ServicePeer::start_with_presentation(
        &host,
        std::sync::Arc::new(OtherServiceTarget(inspect_contract())),
    )
    .await;
    let (status, reply) = peer
        .exchange(Request::Presentation(ResourceRequest {
            attachment: peer.binding.attachment.clone(),
            resource: service_resource(),
        }))
        .await;
    assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
    assert!(matches!(
        reply,
        Response::Rejected(error)
            if error.code == ErrorCode::Standard(StandardErrorCode::NotFound)
    ));
}
