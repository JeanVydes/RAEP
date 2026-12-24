//! Session-scoped public resource resolution for the host fixture.
use super::*;
impl ResourceAccess<ReferenceDomain> for ReferenceRuntime {
    fn belongs_to<'a>(
        &'a self,
        principal: &'a Principal,
        session: &'a SessionId,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move {
            let state = self.state();
            if !state
                .sessions
                .get(session)
                .is_some_and(|s| s.closed.is_none() && s.create.owner == *principal)
            {
                return Ok(false);
            }
            let owns = |run: &Run| run.session == *session && run.submit.owner == *principal;
            Ok(match resource {
                ResourceRef::Domain(ReferenceResource::Agent(id))=>*id==agent()?,
                ResourceRef::Session(id)=>id==session,
                ResourceRef::Execution(id)=>state.runs.get(id).is_some_and(owns),
                ResourceRef::Domain(ReferenceResource::Message(id))=>state.runs.values().any(|run| owns(run) && (run.input.id==*id || run.events.iter().any(|event| matches!(event,Event::Message(Observed{value:MessageEvent::Opened(message),..}) if message==id)))),
                ResourceRef::Server|ResourceRef::Extension(_)=>false,
            })
        })
    }
    fn resolve<'a>(
        &'a self,
        principal: &'a Principal,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, ResourceResult> {
        Box::pin(async move {
            let ResourceRef::Execution(id) = resource else {
                return Err(RuntimeError::NotFound);
            };
            let state = self.state();
            let run = state
                .runs
                .get(id)
                .filter(|r| r.submit.owner == *principal)
                .ok_or(RuntimeError::NotFound)?;
            let session = state
                .sessions
                .get(&run.session)
                .ok_or(RuntimeError::NotFound)?;
            if session.closed.is_some() {
                return Err(RuntimeError::NotFound);
            }
            Ok(ResourceResult {
                resource: resource.clone(),
                content: run.input.content.clone(),
            })
        })
    }
}
