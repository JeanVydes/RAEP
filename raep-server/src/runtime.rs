//! Immutable, shared host composition. Only installed extensions can be offered.
use crate::operations::OperationRegistry;
use raep_ports::{
    AgentDiscovery, ClientTools, ContentTransfer, ExecutionControl, ExecutionObservationPort,
    InteractionAccess, Presentation, ResourceAccess, SessionAccess, Steering, StreamingInput,
};
use raep_types::{CapabilitySet, ExtensionName, StandardCapability};
use std::sync::Arc;

/// Required runtime contracts plus optional installed providers. Consuming
/// configuration methods ensure an in-use binding cannot change underneath a
/// negotiated connection. The server adds durable recovery from its journal.
pub struct RuntimeBinding {
    agents: Arc<dyn AgentDiscovery>,
    sessions: Arc<dyn SessionAccess>,
    execution: Arc<dyn ExecutionControl>,
    observation: Arc<dyn ExecutionObservationPort>,
    interactions: Arc<dyn InteractionAccess>,
    resources: Arc<dyn ResourceAccess>,
    operations: OperationRegistry,
    client_tools: Option<Arc<dyn ClientTools>>,
    presentation: Option<Arc<dyn Presentation>>,
    steering: Option<Arc<dyn Steering>>,
    streaming_input: Option<Arc<dyn StreamingInput>>,
    content_transfer: Option<Arc<dyn ContentTransfer>>,
    extension_offers: Vec<ExtensionName>,
}

impl RuntimeBinding {
    /// Freezes the core host providers and registered operation contracts.
    pub fn new(
        agents: Arc<dyn AgentDiscovery>,
        sessions: Arc<dyn SessionAccess>,
        execution: Arc<dyn ExecutionControl>,
        observation: Arc<dyn ExecutionObservationPort>,
        interactions: Arc<dyn InteractionAccess>,
        resources: Arc<dyn ResourceAccess>,
        operations: OperationRegistry,
    ) -> Self {
        Self {
            agents,
            sessions,
            execution,
            observation,
            interactions,
            resources,
            operations,
            client_tools: None,
            presentation: None,
            steering: None,
            streaming_input: None,
            content_transfer: None,
            extension_offers: Vec::new(),
        }
    }
    /// Public agent discovery.
    pub fn agents(&self) -> &dyn AgentDiscovery {
        self.agents.as_ref()
    }
    /// Host-owned session lifecycle.
    pub fn sessions(&self) -> &dyn SessionAccess {
        self.sessions.as_ref()
    }
    /// Shared execution admission and cancellation.
    pub fn execution(&self) -> &dyn ExecutionControl {
        self.execution.as_ref()
    }
    /// Host observation source.
    pub fn observation(&self) -> &dyn ExecutionObservationPort {
        self.observation.as_ref()
    }
    /// Interaction response sink.
    pub fn interactions(&self) -> &dyn InteractionAccess {
        self.interactions.as_ref()
    }
    /// Public resource resolver.
    pub fn resources(&self) -> &dyn ResourceAccess {
        self.resources.as_ref()
    }
    /// Exact, immutable contract registry.
    pub fn operations(&self) -> &OperationRegistry {
        &self.operations
    }
    /// Installs steering before negotiation.
    #[must_use]
    pub fn with_steering(mut self, provider: Arc<dyn Steering>) -> Self {
        self.steering = Some(provider);
        self
    }
    /// Installed steering provider.
    pub fn steering(&self) -> Option<&dyn Steering> {
        self.steering.as_deref()
    }
    /// Installs incremental input before negotiation.
    #[must_use]
    pub fn with_streaming_input(mut self, provider: Arc<dyn StreamingInput>) -> Self {
        self.streaming_input = Some(provider);
        self
    }
    /// Installed incremental input provider.
    pub fn streaming_input(&self) -> Option<&dyn StreamingInput> {
        self.streaming_input.as_deref()
    }
    /// Installs chunk transfer before negotiation.
    #[must_use]
    pub fn with_content_transfer(mut self, provider: Arc<dyn ContentTransfer>) -> Self {
        self.content_transfer = Some(provider);
        self
    }
    /// Installed chunk transfer provider.
    pub fn content_transfer(&self) -> Option<&dyn ContentTransfer> {
        self.content_transfer.as_deref()
    }
    /// Installs client-tool settlement before negotiation.
    #[must_use]
    pub fn with_client_tools(mut self, provider: Arc<dyn ClientTools>) -> Self {
        self.client_tools = Some(provider);
        self
    }
    /// Installed client-tool settlement sink.
    pub fn client_tools(&self) -> Option<&dyn ClientTools> {
        self.client_tools.as_deref()
    }
    /// Installs semantic views before negotiation.
    #[must_use]
    pub fn with_presentation(mut self, provider: Arc<dyn Presentation>) -> Self {
        self.presentation = Some(provider);
        self
    }
    /// Installed view provider.
    pub fn presentation(&self) -> Option<&dyn Presentation> {
        self.presentation.as_deref()
    }
    /// Offers a host-defined extension content mechanism before negotiation.
    /// The host that installs it interprets the payload; the offer grants no
    /// permission and needs no invocable operation contract behind it.
    #[must_use]
    pub fn with_extension_offer(mut self, name: ExtensionName) -> Self {
        if !self.extension_offers.contains(&name) {
            self.extension_offers.push(name);
        }
        self
    }
    /// Derives the optional runtime offer. An offer is never a permission.
    pub fn capabilities(&self) -> CapabilitySet {
        let mut set = self.operations.offers().clone();
        for name in &self.extension_offers {
            set.insert_extension(name.clone());
        }
        if self.client_tools().is_some() {
            set.insert(StandardCapability::ClientTools);
        }
        if self.presentation().is_some() {
            set.insert(StandardCapability::Presentation);
        }
        if self.steering().is_some() {
            set.insert(StandardCapability::Steering);
        }
        if self.streaming_input().is_some() {
            set.insert(StandardCapability::StreamingInput);
        }
        if self.content_transfer().is_some() {
            set.insert(StandardCapability::ContentTransfer);
        }
        set
    }
}
