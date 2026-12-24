//! One existing host session. A durable effect and its key belong to this
//! fixture, not the protocol journal. A retry may look up but never replace it.
use super::{execution, input, session, Stage};
use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    AgentDiscovery, ExecutionControl, ExecutionObservationPort, InteractionAccess,
    InvocationContext, ObservationCursor, ResourceAccess, RuntimeError, RuntimeFuture,
    SessionAccess,
};
use raep_reference::*;
use raep_server::{operations::OperationRegistry, runtime::RuntimeBinding};
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Notify;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Effect {
    key: OperationKey<ReferenceResource>,
    fingerprint: Fingerprint,
    input: Message,
    execution: ExecutionId,
}

pub(super) struct Host {
    pub(super) root: PathBuf,
    pub(super) stage: Stage,
    pub(super) finish: Notify,
    pub(super) attach_checked: Notify,
    pub(super) release_attach: Notify,
    pub(super) close_journal: Arc<super::DurableFixture>,
    pub(super) exists_calls: std::sync::atomic::AtomicUsize,
}

pub(super) fn initial_offer(stage: Stage) -> CapabilitySet {
    let mut set = CapabilitySet::new();
    set.insert(StandardCapability::DurableRecovery);
    if stage.is_tool() {
        set.insert(StandardCapability::ClientTools);
    }
    set
}

impl Host {
    pub(super) fn new(
        root: &Path,
        stage: Stage,
        close_journal: Arc<super::DurableFixture>,
    ) -> Arc<Self> {
        Arc::new(Self {
            root: root.into(),
            stage,
            finish: Notify::new(),
            attach_checked: Notify::new(),
            release_attach: Notify::new(),
            close_journal,
            exists_calls: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    pub(super) fn binding(self: &Arc<Self>) -> RuntimeBinding<ReferenceDomain> {
        let binding = RuntimeBinding::new(
            self.clone(),
            self.clone(),
            self.clone(),
            self.clone(),
            self.clone(),
            self.clone(),
            OperationRegistry::<ReferenceDomain>::new(1, 4096, 4096),
        );
        if self.stage.is_tool() {
            binding.with_client_tools(self.clone())
        } else {
            binding
        }
    }

    pub(super) fn record(&self, name: &str) {
        let mut file = OpenOptions::new()
            .append(true)
            .create(true)
            .open(self.root.join(name))
            .unwrap();
        file.write_all(b"+").unwrap();
        file.sync_all().unwrap();
    }

    fn apply_once(&self, effect: &Effect) {
        let path = self.root.join("host-effect");
        match File::create_new(&path) {
            Ok(file) => {
                serde_json::to_writer(&file, effect).unwrap();
                file.sync_all().unwrap();
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let accepted: Effect = serde_json::from_reader(File::open(path).unwrap()).unwrap();
                assert_eq!(
                    &accepted, effect,
                    "reconciliation changed the original effect"
                );
            }
            Err(error) => panic!("host effect: {error}"),
        }
    }
}

impl ExecutionControl<ReferenceDomain> for Host {
    fn submit<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        target: &'a SessionId,
        message: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            self.record("submit-calls");
            // An attaching peer is not the author of a retained submission.
            assert_eq!(ctx.negotiated(), &initial_offer(self.stage));
            assert_eq!(target, &session());
            assert_eq!(message, input("survive process termination"));
            assert_eq!(ctx.key().resource(), &ResourceRef::Session(session()));
            assert_eq!(ctx.key().principal(), ctx.principal());
            assert_eq!(ctx.key().invocation(), ctx.invocation());
            assert_eq!(ctx.invocation().as_str(), "stable-submit");
            if self.stage == Stage::Reserved {
                std::process::exit(85);
            }
            self.apply_once(&Effect {
                key: ctx.key().clone(),
                fingerprint: ctx.fingerprint().clone(),
                input: message,
                execution: execution(),
            });
            if self.stage == Stage::Applied {
                std::process::exit(86);
            }
            Ok(execution())
        })
    }

    fn reconcile_submission<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        target: &'a SessionId,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            self.record("receipt-reads");
            assert_eq!(ctx.negotiated(), &initial_offer(Stage::Reserved));
            assert_eq!(target, &session());
            let file =
                File::open(self.root.join("host-effect")).map_err(|_| RuntimeError::NotFound)?;
            let effect: Effect = serde_json::from_reader(file).unwrap();
            assert_eq!(&effect.key, ctx.key());
            assert_eq!(&effect.fingerprint, ctx.fingerprint());
            Ok(effect.execution)
        })
    }

    fn cancel<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        id: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            self.record("cancel-calls");
            assert_eq!(id, &execution());
            assert!(self.root.join("host-effect").is_file());
            Ok(())
        })
    }
}

impl ExecutionObservationPort<ReferenceDomain> for Host {
    fn next<'a>(
        &'a self,
        id: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        Box::pin(async move {
            assert_eq!(id, &execution());
            assert!(self.root.join("host-effect").is_file());
            if let (true, Some(cursor)) = (self.stage.is_tool(), after) {
                return super::tool::next(self, cursor.as_str()).await;
            }
            let (cursor, lifecycle) = match after.map(ObservationCursor::as_str) {
                None => {
                    self.record("read-active");
                    ("host:running", ExecutionLifecycle::Active)
                }
                Some("host:running") => {
                    self.finish.notified().await;
                    assert_eq!(fs::read(self.root.join("cancel-calls")).unwrap(), b"+");
                    (
                        "host:done",
                        ExecutionLifecycle::Settled {
                            outcome: ExecutionOutcome::Completed {
                                stop_reason: Some("finished despite cancellation".into()),
                            },
                        },
                    )
                }
                Some("host:done") => return Ok(None),
                Some(other) => panic!("unexpected host cursor {other}"),
            };
            Ok(Some((
                ObservationCursor::new(cursor.to_owned())?,
                Event::Execution(ExecutionObservationPayload {
                    execution_id: id.clone(),
                    observation: ExecutionObservation::Lifecycle(lifecycle),
                }),
            )))
        })
    }
}

impl SessionAccess<ReferenceDomain> for Host {
    fn exists<'a>(&'a self, _: &'a Principal, id: &'a SessionId) -> RuntimeFuture<'a, bool> {
        Box::pin(super::close::host_exists(self, id))
    }
    fn create<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a AgentId,
    ) -> RuntimeFuture<'a, SessionId> {
        Box::pin(async { Err(RuntimeError::Unsupported) })
    }
    fn close<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        id: &'a SessionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(super::close::host_close(self, ctx, id))
    }
}

impl AgentDiscovery<ReferenceDomain> for Host {
    fn discover<'a>(&'a self, _: &'a Principal) -> RuntimeFuture<'a, Vec<AgentDescriptor>> {
        Box::pin(async { Ok(vec![]) })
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
        principal: &'a Principal,
        target: &'a SessionId,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move {
            if principal.subject.as_str() != super::auth::TOKEN
                || principal.tenant.is_some()
                || target != &session()
            {
                return Ok(false);
            }
            if resource == &ResourceRef::Session(target.clone()) {
                return Ok(true);
            }
            let path = self.root.join("host-effect");
            if !path.try_exists().unwrap() {
                return Ok(false);
            }
            let accepted: Effect = serde_json::from_reader(File::open(path).unwrap()).unwrap();
            Ok(accepted.key.principal() == principal
                && accepted.key.resource() == &ResourceRef::Session(target.clone())
                && resource == &ResourceRef::Execution(accepted.execution))
        })
    }

    fn resolve<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a ResourceRef,
    ) -> RuntimeFuture<'a, ResourceResult> {
        Box::pin(async { Err(RuntimeError::NotFound) })
    }
}
