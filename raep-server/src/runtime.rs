//! Immutable, shared host composition. Only installed extensions can be offered.
use crate::operations::OperationRegistry;
use raep_ports::{
    AgentDiscovery, ClientTools, ContentTransfer, ExecutionControl, ExecutionObservationPort,
    InteractionAccess, Presentation, ResourceAccess, SessionAccess, Steering, StreamingInput,
};
use raep_types::{CapabilitySet, Domain, ExtensionName, StandardCapability};
use std::sync::Arc;

/// Required runtime contracts plus optional installed providers. Consuming
/// configuration methods ensure an in-use binding cannot change underneath a
/// negotiated connection. The server adds durable recovery from its journal.
pub struct RuntimeBinding<D: Domain> {
    agents: Arc<dyn AgentDiscovery<D>>,
    sessions: Arc<dyn SessionAccess<D>>,
    execution: Arc<dyn ExecutionControl<D>>,
    observation: Arc<dyn ExecutionObservationPort<D>>,
    interactions: Arc<dyn InteractionAccess<D>>,
    resources: Arc<dyn ResourceAccess<D>>,
    operations: OperationRegistry<D>,
    client_tools: Option<Arc<dyn ClientTools<D>>>,
    presentation: Option<Arc<dyn Presentation<D>>>,
    steering: Option<Arc<dyn Steering<D>>>,
    streaming_input: Option<Arc<dyn StreamingInput<D>>>,
    content_transfer: Option<Arc<dyn ContentTransfer<D>>>,
    extension_offers: Vec<ExtensionName>,
}

impl<D: Domain> RuntimeBinding<D> {
    /// Freezes the core host providers and registered operation contracts.
    pub fn new(
        agents: Arc<dyn AgentDiscovery<D>>,
        sessions: Arc<dyn SessionAccess<D>>,
        execution: Arc<dyn ExecutionControl<D>>,
        observation: Arc<dyn ExecutionObservationPort<D>>,
        interactions: Arc<dyn InteractionAccess<D>>,
        resources: Arc<dyn ResourceAccess<D>>,
        operations: OperationRegistry<D>,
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
    pub fn agents(&self) -> &dyn AgentDiscovery<D> {
        self.agents.as_ref()
    }
    /// Host-owned session lifecycle.
    pub fn sessions(&self) -> &dyn SessionAccess<D> {
        self.sessions.as_ref()
    }
    /// Shared execution admission and cancellation.
    pub fn execution(&self) -> &dyn ExecutionControl<D> {
        self.execution.as_ref()
    }
    /// Host observation source.
    pub fn observation(&self) -> &dyn ExecutionObservationPort<D> {
        self.observation.as_ref()
    }
    /// Interaction response sink.
    pub fn interactions(&self) -> &dyn InteractionAccess<D> {
        self.interactions.as_ref()
    }
    /// Public resource resolver.
    pub fn resources(&self) -> &dyn ResourceAccess<D> {
        self.resources.as_ref()
    }
    /// Exact, immutable contract registry.
    pub fn operations(&self) -> &OperationRegistry<D> {
        &self.operations
    }
    /// Installs steering before negotiation.
    #[must_use]
    pub fn with_steering(mut self, provider: Arc<dyn Steering<D>>) -> Self {
        self.steering = Some(provider);
        self
    }
    /// Installed steering provider.
    pub fn steering(&self) -> Option<&dyn Steering<D>> {
        self.steering.as_deref()
    }
    /// Installs incremental input before negotiation.
    #[must_use]
    pub fn with_streaming_input(mut self, provider: Arc<dyn StreamingInput<D>>) -> Self {
        self.streaming_input = Some(provider);
        self
    }
    /// Installed incremental input provider.
    pub fn streaming_input(&self) -> Option<&dyn StreamingInput<D>> {
        self.streaming_input.as_deref()
    }
    /// Installs chunk transfer before negotiation.
    #[must_use]
    pub fn with_content_transfer(mut self, provider: Arc<dyn ContentTransfer<D>>) -> Self {
        self.content_transfer = Some(provider);
        self
    }
    /// Installed chunk transfer provider.
    pub fn content_transfer(&self) -> Option<&dyn ContentTransfer<D>> {
        self.content_transfer.as_deref()
    }
    /// Installs client-tool settlement before negotiation.
    #[must_use]
    pub fn with_client_tools(mut self, provider: Arc<dyn ClientTools<D>>) -> Self {
        self.client_tools = Some(provider);
        self
    }
    /// Installed client-tool settlement sink.
    pub fn client_tools(&self) -> Option<&dyn ClientTools<D>> {
        self.client_tools.as_deref()
    }
    /// Installs semantic views before negotiation.
    #[must_use]
    pub fn with_presentation(mut self, provider: Arc<dyn Presentation<D>>) -> Self {
        self.presentation = Some(provider);
        self
    }
    /// Installed view provider.
    pub fn presentation(&self) -> Option<&dyn Presentation<D>> {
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
