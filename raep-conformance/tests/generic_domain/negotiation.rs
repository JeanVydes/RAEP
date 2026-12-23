//! Domain identity and compatibility negotiation.
use super::*;
use raep_ports::Authentication;
use raep_reference::ReferenceDomain;
use raep_server::{ConnectionError, ProtocolServer, RuntimeBinding, ServerConfig};
use std::sync::Arc;

fn server() -> ProtocolServer<ServiceDomain> {
    let host = Arc::new(ServiceHost::new());
    let runtime = RuntimeBinding::<ServiceDomain>::new(
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host,
        build_registry().unwrap(),
    );
    ProtocolServer::<ServiceDomain>::with_runtime(ServerConfig::default(), runtime).unwrap()
}

#[test]
fn domain_identity_is_explicit_and_distinct_from_protocol_version() {
    let local = ServiceDomain::identity().unwrap();
    let reference = ReferenceDomain::identity().unwrap();
    assert_eq!(local.name.as_str(), "raep.test.service");
    assert_eq!(local.version.as_str(), "1");
    assert_ne!(local.version.as_str(), WIRE_VERSION);
    assert_eq!(reference.name.as_str(), "raep.reference.agent");
    assert_ne!(local, reference);
    assert!(ServiceDomain::compatible_with(&local));
    assert!(!ServiceDomain::compatible_with(&reference));
}

#[test]
fn incompatible_domain_is_rejected_before_a_connection_exists() {
    let server = server();
    let authentication = Authentication {
        principal: Principal {
            subject: SubjectId::generate(),
            tenant: None,
        },
        expires_at_millis: None,
    };
    let offer = Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: vec![],
    };
    assert!(matches!(
        server.negotiate(authentication, offer, 0),
        Err(ConnectionError::DomainMismatch)
    ));
}
