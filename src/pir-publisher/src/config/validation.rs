//! Generic validation of product-declared resources.
use super::layout::PublisherLayout;
use crate::Result;
use pir_pipeline::publisher::PublisherDefinition;
use pir_sync_manager::devnet_generation::DevnetGenerationConfig;
use std::net::SocketAddr;

pub(crate) fn validate(
    management_listen: SocketAddr,
    publishers: &[PublisherDefinition<axum::Router>],
) -> Result<PublisherLayout> {
    validate_with_devnet(management_listen, publishers, None)
}

pub(crate) fn validate_with_devnet(
    management_listen: SocketAddr,
    publishers: &[PublisherDefinition<axum::Router>],
    devnet_generation: Option<&DevnetGenerationConfig>,
) -> Result<PublisherLayout> {
    if !management_listen.ip().is_loopback() {
        return Err("management listener must be loopback".into());
    }
    let mut layout = PublisherLayout::default();
    layout.declare_listener("management", management_listen)?;
    for publisher in publishers {
        if layout.probes.contains_key(publisher.name) {
            return Err(format!("duplicate publisher {}", publisher.name).into());
        }
        for address in &publisher.resources.listeners {
            layout.declare_listener(publisher.name, *address)?;
        }
        for path in &publisher.resources.writable_paths {
            layout.declare_writable_path(publisher.name, path)?;
        }
        layout
            .probes
            .insert(publisher.name, publisher.resources.probes.clone());
    }
    if let Some(devnet) = devnet_generation {
        devnet.validate()?;
        layout.declare_writable_path("devnet_generation", &devnet.state_dir)?;
        if let Some(snapshot_dir) = &devnet.snapshot_dir {
            layout.declare_writable_path("devnet_generation", snapshot_dir)?;
        }
    }
    Ok(layout)
}

#[cfg(any(
    feature = "enhance",
    feature = "status",
    feature = "transparent-history",
    feature = "transparent-detail",
    feature = "receiver",
    feature = "recovery-witness",
    feature = "ironwood"
))]
pub(super) fn active<'a, T>(
    product: &'a Option<super::Product<T>>,
    identity: &'static str,
) -> Result<Option<&'a T>> {
    match product {
        Some(super::Product {
            enabled: true,
            settings,
        }) => settings
            .as_ref()
            .map(Some)
            .ok_or_else(|| format!("enabled {identity} publisher has no settings").into()),
        _ => Ok(None),
    }
}
