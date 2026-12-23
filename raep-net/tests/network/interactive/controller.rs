//! A host-side deferred decision, strictly after the response callback.
use super::*;

impl InteractionAccess<ReferenceDomain> for Calls {
    fn respond_with_controller<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        interaction: &'a InteractionId,
        answer: InteractionAnswer,
        controller: ControllerLease,
    ) -> RuntimeFuture<'a, ()> {
        assert_eq!(controller.session(), session);
        assert!(controller.is_current());
        assert!(self.response.set(controller).is_ok());
        self.respond(ctx, session, interaction, answer)
    }
    fn respond<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        interaction: &'a InteractionId,
        answer: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()> {
        self.answers.fetch_add(1, Ordering::SeqCst);
        self.host.respond(ctx, session, interaction, answer)
    }
}

async fn command(client: &mut Connection, request: Request) -> Response {
    let id = client.send(frame(request)).await.unwrap();
    let item = client.receive_selectable().await.unwrap().unwrap();
    let Frame::Response(response) = item.frame else {
        panic!("expected a correlated response")
    };
    assert_eq!(response.header.metadata.request, id);
    response.message
}

pub(super) async fn after_response(
    original: &mut Connection,
    endpoint: &Endpoint,
    lease: &ControllerLease,
    takeover: bool,
) {
    let binding = original.attachment().unwrap();
    assert_eq!(lease.attachment(), &binding.attachment);
    assert_eq!(lease.session(), &binding.session);
    assert!(lease.is_current());
    // The callback returned success without claiming. A live binding alone
    // must not allow its retained clone to start a new decision.
    assert!(lease.try_admit_once().is_none());
    let mut next = attach(SessionTarget::Existing(binding.session.clone()));
    next.after = original.cursor();
    let (release, wait) = oneshot::channel();
    let deferred = lease.clone();
    let effect = tokio::spawn(async move {
        wait.await.unwrap();
        deferred.is_current()
    });
    if takeover {
        next.access = AttachAccess::ReplaceController {
            expected: binding.attachment.clone(),
        };
    } else {
        let id = binding.attachment.clone();
        let detach = Request::Detach(DetachRequest {
            attachment: id.clone(),
        });
        assert_eq!(command(original, detach).await, Response::Detached(id));
        assert!(!lease.is_current());
    }
    // Same principal, same session, new controller. Its grant cannot be
    // borrowed by the old response even if the former reader is still live.
    let carrier = endpoint.http_sse::<ReferenceDomain>().await.unwrap();
    let mut other = Client::connect(carrier, offer(), 8).await.unwrap();
    let Response::Attached(current) = command(&mut other, Request::Attach(next)).await else {
        panic!("replacement controller was not granted")
    };
    assert_eq!(current.mode, AttachMode::Controller);
    assert_ne!(&current.attachment, lease.attachment());
    release.send(()).unwrap();
    assert!(!effect.await.unwrap());
    other.shutdown().await.unwrap();
}
