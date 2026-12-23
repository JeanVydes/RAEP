//! Bounded single-user notebook. No provider, scheduler or transport state.
use super::work::Draft;
use raep_ports::{
    AgentDiscovery, ExecutionControl, InteractionAccess, InvocationContext, ResourceAccess,
    RuntimeError, RuntimeFuture, SessionAccess,
};
use raep_reference::*;
use std::collections::BTreeMap;
use tokio::sync::{Mutex, Notify};

pub(super) struct Editor {
    owner: Principal,
    agent: AgentId,
    book: Mutex<Option<Book>>,
    changed: Notify,
}

struct Book {
    session: SessionId,
    create: InvocationContext<ReferenceResource>,
    close: Option<InvocationContext<ReferenceResource>>,
    drafts: BTreeMap<ExecutionId, Draft>,
}

pub(super) fn conflict() -> RuntimeError {
    RuntimeError::Conflict {
        reason: "draft or operation already settled".into(),
    }
}

// Host effects must recognize the same admitted key, not a frame ID.
pub(super) fn retry(
    previous: &InvocationContext<ReferenceResource>,
    current: &InvocationContext<ReferenceResource>,
) -> Result<bool, RuntimeError> {
    if previous.key() != current.key() {
        return Ok(false);
    }
    if previous.fingerprint() != current.fingerprint() {
        return Err(conflict());
    }
    Ok(true)
}

impl Editor {
    pub(super) fn new(owner: Principal, agent: AgentId) -> Self {
        Self {
            owner,
            agent,
            book: Mutex::new(None),
            changed: Notify::new(),
        }
    }
    fn check(&self, principal: &Principal) -> Result<(), RuntimeError> {
        if principal == &self.owner {
            Ok(())
        } else {
            Err(RuntimeError::NotFound)
        }
    }
}

impl AgentDiscovery<ReferenceDomain> for Editor {
    fn discover<'a>(&'a self, principal: &'a Principal) -> RuntimeFuture<'a, Vec<AgentDescriptor>> {
        Box::pin(async move {
            self.check(principal)?;
            Ok(vec![AgentDescriptor {
                agent: Agent {
                    id: self.agent.clone(),
                    name: "Copy editor".into(),
                    description: Some("Ask before uppercasing a line.".into()),
                },
                resources: vec![],
            }])
        })
    }
}

impl SessionAccess<ReferenceDomain> for Editor {
    fn create<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        agent: &'a AgentId,
    ) -> RuntimeFuture<'a, SessionId> {
        Box::pin(async move {
            self.check(ctx.principal())?;
            if agent != &self.agent {
                return Err(RuntimeError::NotFound);
            }
            let mut state = self.book.lock().await;
            if let Some(book) = state.as_ref() {
                if retry(&book.create, ctx)? && book.close.is_none() {
                    return Ok(book.session.clone());
                }
                return Err(conflict());
            }
            let session = SessionId::generate();
            *state = Some(Book {
                session: session.clone(),
                create: ctx.clone(),
                close: None,
                drafts: BTreeMap::new(),
            });
            Ok(session)
        })
    }
    fn exists<'a>(
        &'a self,
        principal: &'a Principal,
        session: &'a SessionId,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move {
            Ok(principal == &self.owner
                && self
                    .book
                    .lock()
                    .await
                    .as_ref()
                    .is_some_and(|b| b.close.is_none() && &b.session == session))
        })
    }
    fn close<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            self.check(ctx.principal())?;
            let mut state = self.book.lock().await;
            let book = state
                .as_mut()
                .filter(|b| &b.session == session)
                .ok_or(RuntimeError::NotFound)?;
            if let Some(old) = &book.close {
                return retry(old, ctx)?.then_some(()).ok_or_else(conflict);
            }
            if book.drafts.values().any(Draft::pending) {
                return Err(conflict());
            }
            book.close = Some(ctx.clone());
            Ok(())
        })
    }
}

impl ResourceAccess<ReferenceDomain> for Editor {
    fn belongs_to<'a>(
        &'a self,
        principal: &'a Principal,
        session: &'a SessionId,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move {
            self.check(principal)?;
            let state = self.book.lock().await;
            let Some(book) = state
                .as_ref()
                .filter(|b| b.close.is_none() && &b.session == session)
            else {
                return Ok(false);
            };
            Ok(match resource {
                ResourceRef::Session(id) => id == session,
                ResourceRef::Execution(id) => book.drafts.contains_key(id),
                ResourceRef::Domain(ReferenceResource::Agent(id)) => id == &self.agent,
                _ => false,
            })
        })
    }
    fn resolve<'a>(
        &'a self,
        principal: &'a Principal,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, ResourceResult> {
        Box::pin(async move {
            let ResourceRef::Session(id) = resource else {
                return Err(RuntimeError::NotFound);
            };
            if !self.exists(principal, id).await? {
                return Err(RuntimeError::NotFound);
            }
            Ok(ResourceResult {
                resource: resource.clone(),
                content: Content::new(vec![ContentPart::Text("Copy editor".into())])
                    .map_err(|_| RuntimeError::Unsupported)?,
            })
        })
    }
}

impl ExecutionControl<ReferenceDomain> for Editor {
    fn submit<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        message: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            self.check(ctx.principal())?;
            let mut state = self.book.lock().await;
            let book = state
                .as_mut()
                .filter(|b| b.close.is_none() && &b.session == session)
                .ok_or(RuntimeError::NotFound)?;
            for (id, draft) in &book.drafts {
                if retry(&draft.submit, ctx)? {
                    return Ok(id.clone());
                }
            }
            if book.drafts.len() >= 8 {
                return Err(conflict());
            }
            let id = ExecutionId::generate();
            book.drafts
                .insert(id.clone(), Draft::open(&id, ctx, message)?);
            Ok(id)
        })
    }
    fn cancel<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        execution: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            self.check(ctx.principal())?;
            let mut state = self.book.lock().await;
            let draft = state
                .as_mut()
                .filter(|b| b.close.is_none())
                .and_then(|b| b.drafts.get_mut(execution))
                .ok_or(RuntimeError::NotFound)?;
            draft.finish(execution, ctx, None)?;
            self.changed.notify_waiters();
            Ok(())
        })
    }
}

impl InteractionAccess<ReferenceDomain> for Editor {
    fn respond<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        interaction: &'a InteractionId,
        answer: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            self.check(ctx.principal())?;
            let InteractionAnswer::Approval(decision) = answer else {
                return Err(RuntimeError::Unsupported);
            };
            let mut state = self.book.lock().await;
            let book = state
                .as_mut()
                .filter(|b| b.close.is_none() && &b.session == session)
                .ok_or(RuntimeError::NotFound)?;
            let (id, draft) = book
                .drafts
                .iter_mut()
                .find(|(_, d)| &d.question == interaction)
                .ok_or(RuntimeError::NotFound)?;
            draft.finish(id, ctx, Some(decision))?;
            self.changed.notify_waiters();
            Ok(())
        })
    }
}

mod observation;
