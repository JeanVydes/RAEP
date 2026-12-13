//! One policy over typed requests. Carriers do not define action scopes.

use raep_ports::ScopeCheck;
use raep_types::{
    AttachAccess, AttachmentId, InvocationId, OperationDescriptor, Request, ResourceRef, Scope,
    SessionId, SessionTarget, SideEffect, StandardScope,
};

/// Inputs to authorization and admission after resolving an attachment.
pub(crate) struct RequestAuthority<'a> {
    pub(crate) check: ScopeCheck,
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

/// Return the requested attachment address, without treating it as proof.
pub(crate) fn attachment(request: &Request) -> Option<&AttachmentId> {
    Some(match request {
        Request::Discover(_) | Request::Attach(_) => return None,
        Request::Detach(r) => &r.attachment,
        Request::Close(r) => &r.attachment,
        Request::Resource(r) | Request::Presentation(r) => &r.attachment,
        Request::Submit(r) => &r.attachment,
        Request::Cancel(r) => &r.attachment,
        Request::Invoke(r) => &r.attachment,
        Request::RespondInteraction(r) => &r.attachment,
        Request::Steer(r) => &r.attachment,
        Request::StreamInput(r) => &r.attachment,
        Request::Transfer(r) => &r.attachment,
    })
}

/// Resolve action semantics after looking up the server-issued attachment.
/// Addressed subresources must still be proven to belong to that session;
/// the check it returns is a request for authorization, never a grant.
pub(crate) fn authority<'a>(
    request: &'a Request,
    attached_session: Option<&SessionId>,
    contract: Option<&OperationDescriptor>,
) -> Result<RequestAuthority<'a>, PolicyError> {
    let binding = attachment(request);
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
                    SessionTarget::Create(agent),
                    AttachAccess::AcquireController | AttachAccess::ReplaceController { .. },
                ) => (StandardScope::Control, ResourceRef::Agent(agent.clone())),
                (SessionTarget::Create(_), AttachAccess::Observe) => {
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
                controller_required: contract.side_effect != SideEffect::ReadOnly,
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
