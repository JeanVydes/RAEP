use raep_memory::MemoryAuthorizer;
use raep_ports::{Authentication, ScopeCheck};
use raep_reference::*;
use raep_server::{ConnectionContext, ProtocolServer, RuntimeBinding, ServerConfig};
use std::time::{SystemTime, UNIX_EPOCH};
pub(super) fn now() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}
pub(super) struct Peer {
    pub(super) server: ProtocolServer<ReferenceDomain>,
    pub(super) connection: ConnectionContext,
    pub(super) grants: MemoryAuthorizer<ReferenceResource>,
}
impl Peer {
    pub(super) async fn send(&self, request: Request) -> Response {
        let id = FrameId::generate();
        let frame = Envelope::new(id.clone(), now(), (), request);
        let response = self
            .server
            .dispatch(&self.connection, frame, &self.grants, now())
            .await;
        assert_eq!(response.header.metadata.request, id);
        response.message
    }
    pub(super) fn grant(&mut self, scope: StandardScope, resource: ResourceRef) {
        self.grants.grant(
            self.connection.principal().clone(),
            ScopeCheck::<ReferenceResource> {
                scope: Scope::Standard(scope),
                resource,
                operation: None,
            },
        );
    }
    pub(super) async fn attach(
        binding: RuntimeBinding<ReferenceDomain>,
        capabilities: CapabilitySet,
    ) -> (Self, Attachment) {
        let mut config = ServerConfig::default();
        config.admission.observation_tasks = std::num::NonZeroUsize::MIN;
        config.admission.effect_tasks = std::num::NonZeroUsize::MIN;
        let server = ProtocolServer::<ReferenceDomain>::with_runtime(config, binding).unwrap();
        Self::connected(server, capabilities).create().await
    }
    pub(super) fn connected(
        server: ProtocolServer<ReferenceDomain>,
        capabilities: CapabilitySet,
    ) -> Self {
        let principal = Principal {
            subject: SubjectId::new("alice").unwrap(),
            tenant: None,
        };
        let (connection, _) = server
            .negotiate(
                Authentication {
                    principal,
                    expires_at_millis: None,
                },
                Negotiate {
                    client: ClientId::generate(),
                    domain: ReferenceDomain::identity().unwrap(),
                    capabilities: capabilities.advertised(),
                },
                now(),
            )
            .unwrap();
        let mut peer = Self {
            server,
            connection,
            grants: MemoryAuthorizer::<ReferenceResource>::default(),
        };
        let agent = AgentId::new("demo").unwrap();
        peer.grant(
            StandardScope::Control,
            ResourceRef::Domain(ReferenceResource::Agent(agent.clone())),
        );
        peer
    }
    pub(super) async fn create(self) -> (Self, Attachment) {
        let agent = AgentId::new("demo").unwrap();
        let response = self
            .send(Request::Attach(AttachRequest {
                target: SessionTarget::Create(agent),
                access: AttachAccess::AcquireController,
                after: None,
                invocation: InvocationId::generate(),
            }))
            .await;
        let Response::Attached(binding) = response else {
            panic!("attachment rejected: {response:?}")
        };
        (self, binding)
    }
}
