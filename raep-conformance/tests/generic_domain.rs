#![cfg(test)]
//! Two materially different domain vocabularies over the same RAEP mechanisms.
#[path = "support/auth.rs"]
mod auth;
#[path = "generic_domain/client.rs"]
mod client;
#[path = "generic_domain/http_peer.rs"]
mod http_peer;
#[path = "generic_domain/presentation.rs"]
mod presentation;
#[path = "generic_domain/protocol.rs"]
mod protocol;
mod service_domain;
pub(crate) use raep_types::*;
pub(crate) use service_domain::*;

pub(crate) fn service_resource() -> ResourceRef<ServiceResource> {
    ResourceRef::Domain(ServiceResource::Service("diagnostics".into()))
}

pub(crate) fn view(root: ServiceWidget, fallback: Option<ServiceWidget>) -> View<ServiceDomain> {
    View {
        id: ViewId::new("service-view").unwrap(),
        resource: service_resource(),
        revision: 1,
        title: Some("Diagnostics".into()),
        accessible_label: None,
        root,
        metadata: Default::default(),
        fallback: fallback.map(Box::new),
    }
}
