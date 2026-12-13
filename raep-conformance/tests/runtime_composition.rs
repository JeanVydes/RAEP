#![cfg(test)]
//! Installed providers, peer negotiation and permission are separate requirements.
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    ContentTransfer, InvocationContext, Presentation, RuntimeError, RuntimeFuture, StreamingInput,
};
use raep_types::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[path = "runtime_receipts/peer.rs"]
mod peer;
use peer::Peer;

#[tokio::test]
async fn core_session_create_binds_stable_key_to_target_and_content() {
    let runtime = ReferenceRuntime::new().binding();
    assert!(runtime.streaming_input().is_none());
    assert!(runtime.content_transfer().is_none());
    assert!(runtime.presentation().is_none());
    assert_eq!(runtime.capabilities(), CapabilitySet::new());
    let target = AgentId::new("demo").unwrap();
    let key = OperationKey::new(
        Principal {
            subject: SubjectId::new("alice").unwrap(),
            tenant: None,
        },
        ResourceRef::Agent(target.clone()),
        InvocationId::generate(),
    );
    let context = |tag| {
        InvocationContext::new(
            key.clone(),
            Fingerprint::new([tag; 32]),
            CapabilitySet::new(),
        )
    };
    let sessions = runtime.sessions();
    let first = sessions.create(&context(1), &target).await.unwrap();
    assert_eq!(sessions.create(&context(1), &target).await.unwrap(), first);
    assert!(matches!(
        sessions.create(&context(2), &target).await,
        Err(RuntimeError::Conflict { .. })
    ));
    assert!(sessions
        .create(&context(1), &AgentId::new("other").unwrap())
        .await
        .is_err());
}

#[derive(Default)]
struct Providers {
    inputs: AtomicUsize,
    transfers: AtomicUsize,
    views: AtomicUsize,
}

impl StreamingInput for Providers {
    fn append<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        r: &'a StreamInputRequest,
    ) -> RuntimeFuture<'a, MessageId> {
        Box::pin(async move {
            assert!(ctx
                .negotiated()
                .contains(StandardCapability::StreamingInput));
            assert_eq!(ctx.invocation(), &r.invocation);
            assert_eq!(r.chunk, InputChunk::Part(ContentPart::Text("café".into())));
            self.inputs.fetch_add(1, Ordering::SeqCst);
            Ok(r.message.clone())
        })
    }
}
impl ContentTransfer for Providers {
    fn transfer<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        r: &'a TransferRequest,
    ) -> RuntimeFuture<'a, ResourceId> {
        Box::pin(async move {
            assert!(ctx
                .negotiated()
                .contains(StandardCapability::ContentTransfer));
            assert_eq!(ctx.invocation(), &r.invocation);
            assert_eq!(
                r.chunk,
                TransferChunk::Data(BoundedBytes::new(vec![0, 1, 255]).unwrap())
            );
            self.transfers.fetch_add(1, Ordering::SeqCst);
            Ok(ResourceId::new("blob").unwrap())
        })
    }
}
impl Presentation for Providers {
    fn view<'a>(
        &'a self,
        principal: &'a Principal,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, View> {
        Box::pin(async move {
            assert_eq!(principal.subject.as_str(), "alice");
            self.views.fetch_add(1, Ordering::SeqCst);
            Ok(View {
                id: ViewId::new("summary").unwrap(),
                resource: resource.clone(),
                revision: 1,
                title: None,
                accessible_label: None,
                root: Component::Text {
                    text: "ready".into(),
                },
                metadata: Default::default(),
                fallback: None,
            })
        })
    }
}

fn offered() -> CapabilitySet {
    [
        StandardCapability::StreamingInput,
        StandardCapability::ContentTransfer,
        StandardCapability::Presentation,
    ]
    .into_iter()
    .collect()
}

fn requests(binding: &Attachment) -> [Request; 3] {
    let attachment = binding.attachment.clone();
    let resource = ResourceRef::Session(binding.session.clone());
    [
        Request::StreamInput(StreamInputRequest {
            attachment: attachment.clone(),
            invocation: InvocationId::generate(),
            message: MessageId::generate(),
            index: 0,
            chunk: InputChunk::Part(ContentPart::Text("café".into())),
        }),
        Request::Transfer(TransferRequest {
            attachment: attachment.clone(),
            invocation: InvocationId::generate(),
            resource: resource.clone(),
            offset: 0,
            chunk: TransferChunk::Data(BoundedBytes::new(vec![0, 1, 255]).unwrap()),
        }),
        Request::Presentation(ResourceRequest {
            attachment,
            resource,
        }),
    ]
}
fn grant(peer: &mut Peer, binding: &Attachment) {
    for scope in [StandardScope::Observe, StandardScope::Interact] {
        peer.grant(scope, ResourceRef::Session(binding.session.clone()));
    }
}
async fn rejects(peer: &Peer, binding: &Attachment, code: StandardErrorCode) {
    for request in requests(binding) {
        let response = peer.send(request).await;
        let Response::Rejected(error) = response else {
            panic!("unexpected reply {response:?}")
        };
        assert_eq!(error.code, ErrorCode::Standard(code.clone()));
    }
}

#[tokio::test]
async fn installed_capabilities_execute_only_after_negotiation_and_authorization() {
    let providers = Arc::new(Providers::default());
    let runtime = || {
        ReferenceRuntime::new()
            .binding()
            .with_content_transfer(providers.clone())
            .with_streaming_input(providers.clone())
            .with_presentation(providers.clone())
    };
    assert_eq!(runtime().capabilities(), offered());
    for (host, offer) in [
        (ReferenceRuntime::new().binding(), offered()),
        (runtime(), CapabilitySet::new()),
    ] {
        let (mut peer, binding) = Peer::attach(host, offer).await;
        assert_eq!(peer.connection.capabilities(), &CapabilitySet::new());
        grant(&mut peer, &binding);
        rejects(&peer, &binding, StandardErrorCode::CapabilityRequired).await;
    }
    let (mut peer, binding) = Peer::attach(runtime(), offered()).await;
    assert_eq!(peer.connection.capabilities(), &offered());
    rejects(&peer, &binding, StandardErrorCode::Forbidden).await;
    grant(&mut peer, &binding);
    let [input, transfer, view] = requests(&binding);
    let Request::StreamInput(r) = &input else {
        panic!("expected input")
    };
    for _ in 0..2 {
        assert_eq!(
            peer.send(input.clone()).await,
            Response::InputReceived(r.message.clone())
        );
        assert_eq!(
            peer.send(transfer.clone()).await,
            Response::Transferred(ResourceId::new("blob").unwrap())
        );
    }
    let response = peer.send(view).await;
    let Response::Presentation(view) = response else {
        panic!("unexpected reply {response:?}")
    };
    assert_eq!(view.resource, ResourceRef::Session(binding.session));
    assert_eq!(
        view.root,
        Component::Text {
            text: "ready".into()
        }
    );
    for counter in [&providers.views, &providers.inputs, &providers.transfers] {
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }
}
