//! Redacted diagnostics for handshake and request payloads.
use super::*;

impl<A, R> std::fmt::Debug for AgentDescriptor<A, R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AgentDescriptor")
            .field("agent", &"<domain agent>")
            .field("resources", &self.resources.len())
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for DiscoveryResult<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DiscoveryResult")
            .field("agents", &self.agents.len())
            .field("operations", &self.operations.len())
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for AttachRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AttachRequest")
            .field("after", &self.after)
            .field("target", &self.target)
            .field("access", &self.access)
            .field("invocation", &self.invocation)
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for ResourceRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResourceRequest")
            .field("attachment", &self.attachment)
            .field("resource", &self.resource)
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for ResourceResult<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResourceResult")
            .field("resource", &self.resource)
            .field("content", &"<domain content>")
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for SubmitRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SubmitRequest")
            .field("attachment", &self.attachment)
            .field("invocation", &self.invocation)
            .field("message", &"<domain message>")
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for InvokeRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InvokeRequest")
            .field("attachment", &self.attachment)
            .field("invocation", &self.invocation)
            .field("contract", &self.contract)
            .field("resource", &self.resource)
            .field("input", &"<redacted>")
            .finish()
    }
}

impl<A> std::fmt::Debug for InteractionResponse<A> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InteractionResponse")
            .field("attachment", &self.attachment)
            .field("invocation", &self.invocation)
            .field("interaction", &self.interaction)
            .field("answer", &"<domain answer>")
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for SteerRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SteerRequest")
            .field("attachment", &self.attachment)
            .field("invocation", &self.invocation)
            .field("execution", &self.execution)
            .field("content", &"<domain content>")
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for StreamInputRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StreamInputRequest")
            .field("attachment", &self.attachment)
            .field("invocation", &self.invocation)
            .field("message", &"<domain message id>")
            .field("index", &self.index)
            .field("chunk", &self.chunk)
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for TransferRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TransferRequest")
            .field("attachment", &self.attachment)
            .field("invocation", &self.invocation)
            .field("resource", &self.resource)
            .field("offset", &self.offset)
            .field("chunk", &self.chunk)
            .finish()
    }
}
