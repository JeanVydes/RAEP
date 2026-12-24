//! Window termination is independent from receipt settlement.
use super::*;

#[derive(Default)]
struct Existing(AtomicUsize);

impl InteractionAccess<ReferenceDomain> for Existing {
    fn respond<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a SessionId,
        _: &'a InteractionId,
        _: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn default_delegates_once_and_does_not_leave_a_live_window() {
    let f = Fixture::new();
    let host = Existing::default();
    let window = f.window();
    let lease = window.lease.clone();
    window
        .deliver(
            &host,
            &f.context(),
            &InteractionId::generate(),
            InteractionAnswer::Approval(ApprovalDecision::Approve),
        )
        .await
        .unwrap();
    assert_eq!(host.0.load(Ordering::Relaxed), 1);
    assert!(lease.is_current());
    assert!(lease.try_admit_once().is_none());
}

#[tokio::test]
async fn cancellation_closes_the_window_even_if_the_controller_still_holds_control() {
    let f = Fixture::new();
    let host = Paused::default();
    let context = f.context();
    let interaction = InteractionId::generate();
    let window = f.window();
    let lease = window.lease.clone();
    let mut task = Box::pin(window.deliver(
        &host,
        &context,
        &interaction,
        InteractionAnswer::Approval(ApprovalDecision::Approve),
    ));
    tokio::select! {
        _ = host.entered.notified() => (),
        _ = &mut task => panic!("unexpected completion"),
    }
    drop(task);
    assert!(!host.drop_attempt.load(Ordering::Relaxed));
    assert!(lease.is_current());
    assert!(lease.try_admit_once().is_none());
}
