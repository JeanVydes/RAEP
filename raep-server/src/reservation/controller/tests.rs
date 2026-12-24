use super::*;
use crate::{
    attachments::AttachmentSet, connection::ConnectionRegistry, session::PersistenceBinding,
    ServerConfig,
};
use raep_core::{Fingerprint, OperationKey};
use raep_ports::{Authentication, OwnershipLease, RuntimeFuture};
use raep_reference::{
    ApprovalDecision, AttachAccess, CapabilitySet, ClientId, InteractionAnswer, InvocationId,
    Negotiate, Principal, ReferenceDomain, ReferenceResource, ResourceRef, SessionId, SubjectId,
};
use std::{
    num::NonZeroUsize,
    sync::{atomic::AtomicUsize, Barrier},
};
use tokio::sync::Notify;

struct Fixture {
    session: Arc<Session<ReferenceDomain>>,
    connection: ConnectionContext,
    id: AttachmentId,
    generation: u64,
    registry: ConnectionRegistry,
}

impl Fixture {
    fn new() -> Self {
        let session = Session::new(SessionId::generate(), &ServerConfig::default(), false).unwrap();
        let principal = Principal {
            subject: SubjectId::generate(),
            tenant: None,
        };
        let (connection, _) = ConnectionContext::establish(
            Authentication {
                principal: principal.clone(),
                expires_at_millis: None,
            },
            Negotiate {
                client: ClientId::generate(),
                domain: ReferenceDomain::identity().unwrap(),
                capabilities: vec![],
            },
            ReferenceDomain::identity().unwrap(),
            &CapabilitySet::new(),
            &CapabilitySet::new(),
            1,
            0,
        )
        .unwrap();
        let registry = ConnectionRegistry::new(NonZeroUsize::MIN);
        registry.insert(connection.clone(), 0, None).unwrap();
        let id = AttachmentId::generate();
        let generation = session
            .state()
            .attachments
            .bind(&id, principal, AttachAccess::AcquireController, None, 0)
            .unwrap();
        Self {
            session,
            connection,
            id,
            generation,
            registry,
        }
    }

    fn window(&self) -> ControllerWindow<ReferenceDomain> {
        ControllerWindow::new(
            &self.session,
            0,
            None,
            self.connection.clone(),
            self.id.clone(),
            self.generation,
            RequestClock::new(0),
        )
    }

    fn takeover(&self) {
        self.session
            .state()
            .attachments
            .bind(
                &AttachmentId::generate(),
                self.connection.principal().clone(),
                AttachAccess::ReplaceController {
                    expected: self.id.clone(),
                },
                None,
                0,
            )
            .unwrap();
    }

    fn context(&self) -> InvocationContext<ReferenceResource> {
        let key = OperationKey::new(
            self.connection.principal().clone(),
            ResourceRef::Session(self.session.id().clone()),
            InvocationId::generate(),
        );
        InvocationContext::new(key, Fingerprint::new([0; 32]), CapabilitySet::new())
    }
}

#[derive(Default)]
struct Paused {
    entered: Notify,
    resume: Notify,
    drop_attempt: AtomicBool,
}

struct OnCancel<'a>(&'a AtomicBool, ControllerLease);

impl Drop for OnCancel<'_> {
    fn drop(&mut self) {
        if self.1.try_admit_once().is_some() {
            self.0.store(true, Ordering::Relaxed);
        }
    }
}

impl InteractionAccess<ReferenceDomain> for Paused {
    fn respond<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a SessionId,
        _: &'a InteractionId,
        _: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Err(RuntimeError::Unsupported) })
    }
    fn respond_with_controller<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a SessionId,
        _: &'a InteractionId,
        _: InteractionAnswer,
        lease: ControllerLease,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            assert!(lease.is_current());
            let _probe = OnCancel(&self.drop_attempt, lease.clone());
            self.entered.notify_one();
            self.resume.notified().await;
            let _decision = lease.try_admit_once().ok_or_else(|| RuntimeError::Denied {
                reason: "lost responder".into(),
            })?;
            Ok(())
        })
    }
}

async fn deny_after(change: impl FnOnce(&Fixture)) {
    let f = Fixture::new();
    let paused = Paused::default();
    let ctx = f.context();
    let id = InteractionId::generate();
    let answer = InteractionAnswer::Approval(ApprovalDecision::Approve);
    let response = f.window().deliver(&paused, &ctx, &id, answer);
    let (result, ()) = tokio::join!(response, async {
        paused.entered.notified().await;
        change(&f);
        paused.resume.notify_one();
    });
    assert!(matches!(result, Err(RuntimeError::Denied { .. })));
}

#[tokio::test]
async fn paused_host_cannot_use_a_previous_generation() {
    deny_after(Fixture::takeover).await;
    deny_after(|f| {
        f.session.state().attachments.detach(&f.id).unwrap();
    })
    .await;
    deny_after(|f| {
        let mut state = f.session.state();
        state.attachments.detach(&f.id).unwrap();
        let new = state
            .attachments
            .bind(
                &f.id,
                f.connection.principal().clone(),
                AttachAccess::AcquireController,
                None,
                0,
            )
            .unwrap();
        assert_ne!(f.generation, new);
    })
    .await;
    deny_after(|f| f.registry.release_connection(f.connection.id())).await;
    deny_after(|f| assert!(f.session.state().attachments.begin_close())).await;
}

#[tokio::test]
async fn reload_with_identical_binding_and_lost_local_ownership_fail_closed() {
    deny_after(|f| {
        let mut state = f.session.state();
        state.epoch = 1;
        state.attachments = AttachmentSet::new(1);
        let reset = state
            .attachments
            .bind(
                &f.id,
                f.connection.principal().clone(),
                AttachAccess::AcquireController,
                None,
                0,
            )
            .unwrap();
        assert_eq!(reset, f.generation);
    })
    .await;
    deny_after(|f| f.session.state().persistence = PersistenceBinding::ReloadRequired).await;
    deny_after(|f| {
        f.session.state().persistence = PersistenceBinding::Owned(OwnershipLease {
            resource: f.session.id().to_string(),
            owner: "stale".into(),
            fencing_token: 1,
            expires_at_millis: 1,
        });
    })
    .await;
}

#[test]
fn narrower_request_expiry_denies_even_while_registered_connection_is_live() {
    let f = Fixture::new();
    let end = i64::MAX / 2;
    let request = Authentication {
        principal: f.connection.principal().clone(),
        expires_at_millis: Some(end),
    };
    let narrowed = f
        .registry
        .connection(f.connection.id(), &request, 0)
        .unwrap();
    assert!(f.connection.check_live(end).is_ok());
    let window = ControllerWindow::new(
        &f.session,
        0,
        None,
        narrowed,
        f.id.clone(),
        f.generation,
        RequestClock::new(end),
    );
    assert!(window.lease.try_admit_once().is_none());
}

#[test]
fn one_logical_decision_survives_later_takeover_without_rearming() {
    let f = Fixture::new();
    let window = f.window();
    let barrier = Barrier::new(2);
    let decisions = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            let lease = window.lease.clone();
            let (ready, count) = (&barrier, &decisions);
            scope.spawn(move || {
                ready.wait();
                if lease.try_admit_once().is_some() {
                    count.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    assert_eq!(decisions.load(Ordering::Relaxed), 1);
    assert!(window.lease.is_current());
    assert!(window.lease.try_admit_once().is_none());
    f.takeover();
    assert!(!window.lease.is_current());
    assert_eq!(decisions.load(Ordering::Relaxed), 1);
}

mod cancel;
mod completion;

mod invoke;
