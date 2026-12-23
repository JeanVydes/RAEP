//! One policy over typed requests. Carriers do not define action scopes.

use raep_ports::ScopeCheck;
use raep_types::{
    AttachAccess, AttachmentId, Domain, InvocationId, OperationDescriptor, Request, ResourceRef,
    Scope, SessionId, SessionTarget, SideEffect, StandardScope,
};

/// Inputs to authorization and admission after resolving an attachment.
pub(crate) struct RequestAuthority<'a, D: Domain> {
    pub(crate) check: ScopeCheck<D::Resource>,
    pub(crate) attachment: Option<&'a AttachmentId>,
    pub(crate) invocation: Option<&'a InvocationId>,
    pub(crate) controller_required: bool,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub(crate) enum PolicyError {
    #[error("request must address an authorized attachment")]
    AttachmentRequired,
    #[error("only a controller may create a session")]
    ObserverCannotCreate,
    #[error("operation contract is not registered")]
    UnknownContract,
}

/// Resolve action semantics after looking up the server-issued attachment.
/// Addressed subresources must still be proven to belong to that session;
/// the check it returns is a request for authorization, never a grant.
pub(crate) fn authority<'a, D: Domain>(
    request: &'a Request<D>,
    attached_session: Option<&SessionId>,
    contract: Option<&OperationDescriptor<D::ResourceKind>>,
) -> Result<RequestAuthority<'a, D>, PolicyError> {
    let binding = request.attachment();
    if binding.is_some() && attached_session.is_none() {
        return Err(PolicyError::AttachmentRequired);
    }
    let session = || {
        attached_session
            .cloned()
            .map(ResourceRef::Session)
            .ok_or(PolicyError::AttachmentRequired)
    };
    let standard = |scope, resource, invocation, controller_required| RequestAuthority {
        check: ScopeCheck {
            scope: Scope::Standard(scope),
            resource,
            operation: None,
        },
        attachment: binding,
        invocation,
        controller_required,
    };
    Ok(match request {
        Request::Discover(_) => standard(StandardScope::Discover, ResourceRef::Server, None, false),
        Request::Attach(r) => {
            let (scope, resource) = match (&r.target, &r.access) {
                (
                    SessionTarget::Create(target) | SessionTarget::ScopedCreate { target, .. },
                    AttachAccess::AcquireController | AttachAccess::ReplaceController { .. },
                ) => (StandardScope::Control, D::session_target_resource(target)),
                (
                    SessionTarget::Create(_) | SessionTarget::ScopedCreate { .. },
                    AttachAccess::Observe,
                ) => {
                    return Err(PolicyError::ObserverCannotCreate);
                }
                (
                    SessionTarget::Existing(session),
                    AttachAccess::AcquireController | AttachAccess::ReplaceController { .. },
                ) => (
                    StandardScope::Control,
                    ResourceRef::Session(session.clone()),
                ),
                (SessionTarget::Existing(session), AttachAccess::Observe) => (
                    StandardScope::Observe,
                    ResourceRef::Session(session.clone()),
                ),
            };
            standard(scope, resource, Some(&r.invocation), false)
        }
        Request::Detach(_) => standard(StandardScope::Observe, session()?, None, false),
        Request::Close(r) => standard(
            StandardScope::Control,
            session()?,
            Some(&r.invocation),
            true,
        ),
        Request::Resource(r) | Request::Presentation(r) => {
            standard(StandardScope::Observe, r.resource.clone(), None, false)
        }
        Request::Submit(r) => standard(
            StandardScope::Interact,
            session()?,
            Some(&r.invocation),
            true,
        ),
        Request::Cancel(r) => standard(
            StandardScope::Control,
            ResourceRef::Execution(r.execution.clone()),
            Some(&r.invocation),
            true,
        ),
        Request::Invoke(r) => {
            let contract = contract
                .filter(|contract| contract.id == r.contract)
                .ok_or(PolicyError::UnknownContract)?;
            RequestAuthority {
                check: ScopeCheck {
                    scope: contract.scope.clone(),
                    resource: r.resource.clone(),
                    operation: Some(r.contract.clone()),
                },
                attachment: binding,
                invocation: Some(&r.invocation),
                controller_required: requires_controller(contract),
            }
        }
        Request::RespondInteraction(r) => standard(
            StandardScope::Interact,
            session()?,
            Some(&r.invocation),
            true,
        ),
        Request::Steer(r) => standard(
            StandardScope::Control,
            ResourceRef::Execution(r.execution.clone()),
            Some(&r.invocation),
            true,
        ),
        Request::StreamInput(r) => standard(
            StandardScope::Interact,
            session()?,
            Some(&r.invocation),
            true,
        ),
        Request::Transfer(r) => standard(
            StandardScope::Interact,
            r.resource.clone(),
            Some(&r.invocation),
            true,
        ),
    })
}

pub(crate) fn is_query_only<D: Domain>(request: &Request<D>) -> bool {
    matches!(
        request,
        Request::Discover(_) | Request::Resource(_) | Request::Presentation(_)
    )
}

pub(crate) fn requires_controller<R>(contract: &OperationDescriptor<R>) -> bool {
    contract.side_effect != SideEffect::ReadOnly
}
