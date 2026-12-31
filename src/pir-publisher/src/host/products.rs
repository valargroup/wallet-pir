//! Generic registration startup; this module has no product dependencies.
use super::{
    listeners::{GatedListeners, ReservedListeners},
    supervision::ProductSupervisor,
};
use pir_pipeline::{
    publisher::{PublisherDefinition, ServiceContext},
    service::{Http, Shutdown},
};

pub(super) fn start_configured(
    publishers: Vec<PublisherDefinition<axum::Router>>,
    listeners: &ReservedListeners,
    chain: Option<pir_pipeline::ingestion::ChainFeed>,
    supervisor: &mut ProductSupervisor,
) {
    start_with(publishers, |s| listeners.http_adapter(s), chain, supervisor);
}

pub(super) fn start_configured_gated(
    publishers: Vec<PublisherDefinition<axum::Router>>,
    listeners: &GatedListeners,
    chain: Option<pir_pipeline::ingestion::ChainFeed>,
    supervisor: &mut ProductSupervisor,
) {
    start_with(publishers, |s| listeners.http_adapter(s), chain, supervisor);
}

fn start_with<F>(
    publishers: Vec<PublisherDefinition<axum::Router>>,
    make_http: F,
    chain: Option<pir_pipeline::ingestion::ChainFeed>,
    supervisor: &mut ProductSupervisor,
) where
    F: Fn(Shutdown) -> Http<axum::Router>,
{
    for publisher in publishers {
        let name = publisher.name;
        let probes = publisher.resources.probes.clone();
        let shutdown = Shutdown::default();
        let context = ServiceContext {
            http: make_http(shutdown.clone()),
            shutdown: shutdown.clone(),
            chain: chain.clone().filter(|_| publisher.follows_chain()),
        };
        supervisor.start(name, probes, publisher.start(context), shutdown);
    }
}
