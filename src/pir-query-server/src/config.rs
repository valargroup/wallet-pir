//! Static configuration checks never open stores, bind sockets, or read credentials.
use crate::Result;
use pir_sync_manager::devnet_generation::{DevnetGenerationConfig, ResetTarget};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Product<T> {
    pub enabled: bool,
    pub settings: Option<T>,
}

impl<T> Product<T> {
    pub fn active(&self) -> Result<Option<&T>> {
        if !self.enabled {
            return Ok(None);
        }
        self.settings
            .as_ref()
            .map(Some)
            .ok_or_else(|| "enabled query server has no settings".into())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub management_listen: SocketAddr,
    /// The one wallet-facing listener for every enabled product, behind the
    /// external HTTPS edge. Required when an enabled role answers wallets.
    #[serde(default)]
    pub public_listen: Option<SocketAddr>,
    /// Optional devnet generation-ID monitoring and automatic reset configuration.
    /// Omitted on mainnet.
    #[serde(default)]
    pub devnet_generation: Option<DevnetGenerationConfig>,
    #[cfg(feature = "recovery-witness")]
    pub recovery_witness: Option<Product<crate::recovery_witness::Config>>,
    #[cfg(feature = "receiver")]
    pub receiver: Option<Product<crate::receiver::Config>>,
    #[cfg(feature = "ironwood")]
    pub registry: Option<Product<crate::ironwood::RoleConfig>>,
    #[cfg(feature = "ironwood")]
    pub discovery: Option<Product<crate::ironwood::RoleConfig>>,
    #[cfg(feature = "enhance")]
    pub enhance: Option<Product<crate::enhance::service::ServingRole>>,
    #[cfg(feature = "status")]
    pub status: Option<Product<crate::status::RoleConfig>>,
    #[cfg(feature = "transparent-history")]
    pub transparent_history: Option<Product<crate::transparent::history::process::HistoryProcess>>,
    #[cfg(feature = "transparent-detail")]
    pub transaction_details: Option<Product<crate::transparent::tx_detail::process::DetailProcess>>,
}

#[cfg(any(feature = "transparent-history", feature = "transparent-detail"))]
const ORDINARY_VERIFY: &str =
    "product verify_only is reserved for pir-query-server --verify-only; remove it from serving configuration";
#[cfg(any(feature = "transparent-history", feature = "transparent-detail"))]
const SERVING_PUBLISHER: &str =
    "Transparent serving requires an HTTPS publisher; only --verify-only checks local state";

/// The one Transparent section a `--verify-only` run checks.
pub enum Verification<'a> {
    #[cfg(feature = "transparent-history")]
    History(&'a crate::transparent::history::process::HistoryProcess),
    #[cfg(feature = "transparent-detail")]
    Detail(&'a crate::transparent::tx_detail::process::DetailProcess),
    #[doc(hidden)]
    _Unused(std::marker::PhantomData<&'a ()>),
}

#[derive(Default)]
pub struct Layout {
    pub listeners: BTreeMap<SocketAddr, &'static str>,
    /// Products whose wallet routes are served on `public_listen`.
    pub public: Vec<&'static str>,
    pub roots: Vec<(&'static str, PathBuf)>,
    /// Enabled products, each reporting its own typed readiness to the host.
    pub products: Vec<&'static str>,
}

pub fn active<T>(product: &Option<Product<T>>) -> Result<Option<&T>> {
    product
        .as_ref()
        .map(Product::active)
        .transpose()
        .map(Option::flatten)
}

pub fn private(addr: SocketAddr) -> bool {
    match addr.ip() {
        IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local(),
    }
}

impl Layout {
    fn listener(&mut self, owner: &'static str, addr: SocketAddr) -> Result<()> {
        if !private(addr) || addr.port() == 0 {
            return Err("query server listeners need a fixed loopback or private address".into());
        }
        if self.listeners.keys().any(|other| {
            other == &addr
                || (other.port() == addr.port()
                    && (other.ip().is_unspecified() || addr.ip().is_unspecified()))
        }) {
            return Err(format!("conflicting query server listeners at {addr}").into());
        }
        self.listeners.insert(addr, owner);
        Ok(())
    }

    /// Record a product's wallet routes on `public_listen`. Enhance and
    /// Status wallet roles have no other wallet listener and require it;
    /// Transparent providers keep serving fleet routers on their own `listen`
    /// and join the shared listener only when it is configured.
    #[cfg(any(
        feature = "enhance",
        feature = "status",
        feature = "transparent-history",
        feature = "transparent-detail",
        feature = "receiver",
        feature = "recovery-witness",
        feature = "ironwood"
    ))]
    fn wallets(
        &mut self,
        owner: &'static str,
        public: Option<SocketAddr>,
        required: bool,
    ) -> Result<()> {
        match public {
            Some(_) => self.public.push(owner),
            None if required => {
                return Err(format!("{owner} answers wallets on public_listen; set it").into())
            }
            None => {}
        }
        Ok(())
    }

    #[cfg_attr(
        not(any(
            feature = "enhance",
            feature = "status",
            feature = "transparent-history",
            feature = "transparent-detail",
            feature = "receiver",
            feature = "recovery-witness",
            feature = "ironwood"
        )),
        allow(dead_code)
    )]
    fn root(&mut self, owner: &'static str, root: &Path) -> Result<()> {
        if !root.is_absolute() {
            return Err("query server state paths must be absolute".into());
        }
        let path = normalize(root)?;
        if self.roots.iter().any(|(other, existing)| {
            *other != owner && (path.starts_with(existing) || existing.starts_with(&path))
        }) {
            return Err("enabled query servers have overlapping writable state paths".into());
        }
        self.roots.push((owner, path));
        Ok(())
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
    fn product(&mut self, name: &'static str) {
        self.products.push(name);
    }
}

#[cfg_attr(
    not(any(
        feature = "enhance",
        feature = "status",
        feature = "transparent-history",
        feature = "transparent-detail",
        feature = "receiver",
        feature = "recovery-witness",
        feature = "ironwood"
    )),
    allow(dead_code)
)]
fn normalize(path: &Path) -> Result<PathBuf> {
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::ParentDir => {
                result.pop();
            }
            std::path::Component::CurDir => {}
            _ => {
                result.push(component);
                if result.exists() {
                    result = result.canonicalize()?;
                }
            }
        }
    }
    Ok(result)
}

impl Config {
    /// Select the sole enabled compiled Transparent section for one-shot
    /// verification. Any other enabled product is refused, so a verification
    /// run cannot start serving work.
    pub fn verification(&self) -> Result<Verification<'_>> {
        #[allow(unused_mut)]
        let mut selected = Vec::new();
        #[cfg(feature = "receiver")]
        if self.receiver.as_ref().is_some_and(|p| p.enabled) {
            return Err(
                "--verify-only accepts only a Transparent section; disable receiver".into(),
            );
        }
        #[cfg(feature = "recovery-witness")]
        if self.recovery_witness.as_ref().is_some_and(|p| p.enabled) {
            return Err(
                "--verify-only accepts only a Transparent section; disable recovery_witness".into(),
            );
        }
        #[cfg(feature = "ironwood")]
        if self.registry.as_ref().is_some_and(|p| p.enabled) {
            return Err(
                "--verify-only accepts only a Transparent section; disable registry".into(),
            );
        }
        #[cfg(feature = "ironwood")]
        if self.discovery.as_ref().is_some_and(|p| p.enabled) {
            return Err(
                "--verify-only accepts only a Transparent section; disable discovery".into(),
            );
        }
        #[cfg(feature = "enhance")]
        if self.enhance.as_ref().is_some_and(|p| p.enabled) {
            return Err("--verify-only accepts only a Transparent section; disable enhance".into());
        }
        #[cfg(feature = "status")]
        if self.status.as_ref().is_some_and(|p| p.enabled) {
            return Err("--verify-only accepts only a Transparent section; disable status".into());
        }
        #[cfg(feature = "transparent-history")]
        if let Some(worker) = active(&self.transparent_history)? {
            selected.push(Verification::History(worker));
        }
        #[cfg(feature = "transparent-detail")]
        if let Some(worker) = active(&self.transaction_details)? {
            selected.push(Verification::Detail(worker));
        }
        if selected.len() != 1 {
            return Err(
                "--verify-only requires exactly one enabled transparent_history or transaction_details section"
                    .into(),
            );
        }
        Ok(selected.pop().unwrap())
    }

    pub fn validate(&self) -> Result<Layout> {
        let mut layout = Layout::default();
        if !self.management_listen.ip().is_loopback() {
            return Err("management listener must be loopback".into());
        }
        layout.listener("management", self.management_listen)?;
        if let Some(public) = self.public_listen {
            layout.listener("public", public)?;
        }
        #[cfg(feature = "receiver")]
        if let Some(role) = active(&self.receiver)? {
            role.validate()?;
            layout.wallets("receiver", self.public_listen, true)?;
            layout.root("receiver", &role.state_dir)?;
            layout.product("receiver");
        }
        #[cfg(feature = "recovery-witness")]
        if let Some(role) = active(&self.recovery_witness)? {
            role.validate()?;
            layout.wallets("recovery_witness", self.public_listen, true)?;
            layout.root("recovery_witness", &role.state_dir)?;
            layout.product("recovery_witness");
        }
        #[cfg(feature = "ironwood")]
        if let Some(role) = active(&self.registry)? {
            role.validate(ironwood_shared::PirDomain::Registry)?;
            layout.wallets("registry", self.public_listen, true)?;
            layout.root("registry", &role.state_dir)?;
            layout.product("registry");
        }
        #[cfg(feature = "ironwood")]
        if let Some(role) = active(&self.discovery)? {
            role.validate(ironwood_shared::PirDomain::Discovery)?;
            layout.wallets("discovery", self.public_listen, true)?;
            layout.root("discovery", &role.state_dir)?;
            layout.product("discovery");
        }
        #[cfg(feature = "enhance")]
        if let Some(role) = active(&self.enhance)? {
            role.validate()?;
            if role.serves_wallets() {
                layout.wallets("enhance", self.public_listen, true)?;
            }
            for addr in role.listens() {
                layout.listener("enhance", addr)?;
            }
            layout.root("enhance", role.state_dir())?;
            layout.product("enhance");
        }
        #[cfg(feature = "status")]
        if let Some(role) = active(&self.status)? {
            role.validate()?;
            if role.serves_wallets() {
                layout.wallets("status", self.public_listen, true)?;
            }
            for address in role.listens() {
                layout.listener("status", address)?;
            }
            layout.root("status", role.state_dir())?;
            layout.product("status");
        }
        #[cfg(feature = "transparent-history")]
        if let Some(worker) = active(&self.transparent_history)? {
            if worker.verify_only {
                return Err(ORDINARY_VERIFY.into());
            }
            if worker.publisher.is_none() {
                return Err(SERVING_PUBLISHER.into());
            }
            layout.listener("transparent_history", worker.listen)?;
            layout.wallets("transparent_history", self.public_listen, false)?;
            layout.root("transparent_history", &worker.shard_dir)?;
            layout.product("transparent_history");
        }
        #[cfg(feature = "transparent-detail")]
        if let Some(worker) = active(&self.transaction_details)? {
            if worker.verify_only {
                return Err(ORDINARY_VERIFY.into());
            }
            if worker.publisher.is_none() {
                return Err(SERVING_PUBLISHER.into());
            }
            layout.listener("transaction_details", worker.listen)?;
            layout.wallets("transaction_details", self.public_listen, false)?;
            if let Some(path) = &worker.state_dir {
                layout.root("transaction_details", path)?;
            }
            if let Some(path) = &worker.publication_dir {
                layout.root("transaction_details", path)?;
            }
            layout.product("transaction_details");
        }
        if self.public_listen.is_some() && layout.public.is_empty() {
            return Err("public_listen is set but no enabled role answers wallets".into());
        }
        if let Some(devnet) = &self.devnet_generation {
            devnet.validate()?;
            layout.root("devnet_generation", &devnet.state_dir)?;
            if let Some(snap_dir) = &devnet.snapshot_dir {
                layout.root("devnet_generation", snap_dir)?;
            }
        }
        Ok(layout)
    }

    /// Returns reset targets for every query-server-owned derived state directory.
    pub(crate) fn reset_targets(&self, layout: &Layout) -> Vec<ResetTarget> {
        let mut grouped: BTreeMap<&'static str, Vec<PathBuf>> = BTreeMap::new();
        for (owner, path) in &layout.roots {
            if *owner == "devnet_generation" {
                continue;
            }
            #[cfg(feature = "ironwood")]
            if (*owner == "registry"
                && active(&self.registry)
                    .ok()
                    .flatten()
                    .is_some_and(|r| r.synchronization.is_none()))
                || (*owner == "discovery"
                    && active(&self.discovery)
                        .ok()
                        .flatten()
                        .is_some_and(|r| r.synchronization.is_none()))
            {
                continue;
            }
            grouped.entry(*owner).or_default().push(path.clone());
        }
        grouped
            .into_iter()
            .filter_map(|(product, mut dirs)| {
                let first = dirs.drain(..1).next()?;
                Some(ResetTarget {
                    product: product.to_owned(),
                    state_dir: first,
                    snapshot_product: None,
                    extra_wipe_dirs: dirs,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(all(
        feature = "enhance",
        feature = "status",
        feature = "transparent-history",
        feature = "transparent-detail",
        feature = "receiver"
    ))]
    #[test]
    fn all_product_example_serves_complete_products() {
        let config: Config = serde_json::from_str(include_str!(
            "../../../tools/deploy/query-server/query-server.example.json"
        ))
        .unwrap();
        let layout = config.validate().unwrap();
        assert_eq!(layout.products.len(), 5);
        // Management, the one shared wallet listener, Enhance and Status
        // private control listeners, and one provider listener per
        // Transparent product.
        assert_eq!(layout.listeners.len(), 6);
        assert_eq!(layout.public.len(), 5);
    }

    #[cfg(feature = "transparent-history")]
    #[test]
    fn disabled_products_need_no_settings_or_files() {
        let config: Config = serde_json::from_value(serde_json::json!({
            "management_listen": "127.0.0.1:18080",
            "transparent_history": {"enabled": false}
        }))
        .unwrap();
        let layout = config.validate().unwrap();
        assert_eq!(layout.listeners.len(), 1);
        assert!(layout.roots.is_empty());
    }

    #[test]
    fn overlapping_and_symlinked_state_is_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let mut layout = Layout::default();
        layout.root("one", temp.path()).unwrap();
        assert!(layout.root("two", &temp.path().join("child")).is_err());
        #[cfg(unix)]
        {
            let link = temp.path().join("alias");
            std::os::unix::fs::symlink(temp.path(), &link).unwrap();
            assert!(layout.root("two", &link).is_err());
        }
    }

    #[test]
    fn listener_conflicts_and_unknown_options_are_rejected() {
        let mut layout = Layout::default();
        let addr = "127.0.0.1:18080".parse().unwrap();
        layout.listener("one", addr).unwrap();
        assert!(layout.listener("two", addr).is_err());
        assert!(serde_json::from_str::<Config>(
            r#"{"management_listen":"127.0.0.1:18080","typo":true}"#
        )
        .is_err());
    }

    #[cfg(not(feature = "transparent-history"))]
    #[test]
    fn history_section_requires_the_compiled_product() {
        let raw =
            r#"{"management_listen":"127.0.0.1:18080","transparent_history":{"enabled":false}}"#;
        assert!(serde_json::from_str::<Config>(raw).is_err());
    }

    #[cfg(not(feature = "transparent-detail"))]
    #[test]
    fn detail_section_requires_the_compiled_product() {
        let raw =
            r#"{"management_listen":"127.0.0.1:18080","transaction_details":{"enabled":false}}"#;
        assert!(serde_json::from_str::<Config>(raw).is_err());
    }

    #[cfg(feature = "transparent-detail")]
    #[test]
    fn disabled_detail_needs_no_settings_and_does_no_work() {
        let config: Config = serde_json::from_value(serde_json::json!({
            "management_listen": "127.0.0.1:18080",
            "transaction_details": {"enabled": false}
        }))
        .unwrap();
        let layout = config.validate().unwrap();
        assert_eq!(layout.listeners.len(), 1);
        assert!(layout.roots.is_empty() && layout.products.is_empty());
        assert!(config.verification().is_err());
    }

    #[cfg(any(feature = "transparent-history", feature = "transparent-detail"))]
    fn transparent(section: &str, verify_only: bool) -> Config {
        let temp = std::env::temp_dir().join("pir-query-server-verify-config");
        let settings = match section {
            "transparent_history" => serde_json::json!({
                "publisher": "https://publisher.example",
                "publisher_network": "main",
                "publisher_genesis": "00".repeat(32),
                "listen": "127.0.0.1:18092",
                "shard_dir": temp.join("history"),
                "verify_only": verify_only,
            }),
            _ => serde_json::json!({
                "publisher": "https://publisher.example",
                "publisher_network": "main",
                "publisher_genesis": "00".repeat(32),
                "state_dir": temp.join("detail-state"),
                "listen": "127.0.0.1:18095",
                "role": "combined",
                "publication_dir": temp.join("detail"),
                "verify_only": verify_only,
            }),
        };
        serde_json::from_value(serde_json::json!({
            "management_listen": "127.0.0.1:18080",
            section: {"enabled": true, "settings": settings},
        }))
        .unwrap()
    }

    #[cfg(any(feature = "transparent-history", feature = "transparent-detail"))]
    #[test]
    fn verification_selects_one_section_and_ordinary_startup_rejects_it() {
        let sections = [
            #[cfg(feature = "transparent-history")]
            "transparent_history",
            #[cfg(feature = "transparent-detail")]
            "transaction_details",
        ];
        for section in sections {
            assert!(transparent(section, false).validate().is_ok(), "{section}");
            assert!(
                transparent(section, false).verification().is_ok(),
                "{section}"
            );
            let error = transparent(section, true).validate().err().unwrap();
            assert!(error.to_string().contains("--verify-only"), "{section}");
            assert!(
                transparent(section, true).verification().is_ok(),
                "{section}"
            );
        }
        let none: Config =
            serde_json::from_str(r#"{"management_listen":"127.0.0.1:18080"}"#).unwrap();
        assert!(none.verification().is_err());
    }

    #[cfg(any(feature = "transparent-history", feature = "transparent-detail"))]
    #[test]
    fn serving_requires_a_publisher_but_local_verification_does_not() {
        let sections = [
            #[cfg(feature = "transparent-history")]
            "transparent_history",
            #[cfg(feature = "transparent-detail")]
            "transaction_details",
        ];
        for section in sections {
            let mut config = transparent(section, false);
            #[cfg(feature = "transparent-history")]
            if let Some(settings) = config
                .transparent_history
                .as_mut()
                .and_then(|p| p.settings.as_mut())
            {
                settings.publisher = None;
            }
            #[cfg(feature = "transparent-detail")]
            if let Some(settings) = config
                .transaction_details
                .as_mut()
                .and_then(|p| p.settings.as_mut())
            {
                settings.publisher = None;
            }
            let error = config.validate().err().unwrap();
            assert!(error.to_string().contains("HTTPS publisher"), "{section}");
            assert!(config.verification().is_ok(), "{section}");
        }
    }

    #[cfg(all(feature = "transparent-history", feature = "transparent-detail"))]
    #[test]
    fn verification_refuses_two_transparent_sections() {
        let mut config = transparent("transparent_history", false);
        config.transaction_details = transparent("transaction_details", false).transaction_details;
        assert!(config.validate().is_ok());
        assert!(config.verification().is_err());
    }

    #[cfg(all(
        any(feature = "transparent-history", feature = "transparent-detail"),
        any(feature = "enhance", feature = "status")
    ))]
    #[test]
    fn verification_refuses_other_enabled_products() {
        let section = if cfg!(feature = "transparent-history") {
            "transparent_history"
        } else {
            "transaction_details"
        };
        let other = if cfg!(feature = "enhance") {
            "enhance"
        } else {
            "status"
        };
        // Settings are irrelevant: the enabled flag alone refuses verification.
        let config: Config = serde_json::from_value(serde_json::json!({
            "management_listen": "127.0.0.1:18080",
            other: {"enabled": true},
            section: {"enabled": false},
        }))
        .unwrap();
        let error = config.verification().err().unwrap();
        assert!(error.to_string().contains(other), "{error}");
    }

    #[test]
    fn public_listener_needs_a_wallet_role_and_its_own_port() {
        let config: Config = serde_json::from_value(serde_json::json!({
            "management_listen": "127.0.0.1:18080",
            "public_listen": "127.0.0.1:18081",
        }))
        .unwrap();
        assert!(config.validate().is_err());
        let config: Config = serde_json::from_value(serde_json::json!({
            "management_listen": "127.0.0.1:18080",
            "public_listen": "127.0.0.1:18080",
        }))
        .unwrap();
        assert!(config.validate().is_err());
    }

    #[cfg(feature = "status")]
    #[test]
    fn status_wallet_roles_require_the_public_listener() {
        let role = |role: &str| {
            serde_json::json!({"enabled": true, "settings": {
                "role": role, "network_hex": "01".repeat(32),
                "state_dir": "/tmp/pir-query-server-public-status",
                "listen": "127.0.0.1:18090", "publisher": "https://publisher.example",
            }})
        };
        let without: Config = serde_json::from_value(serde_json::json!({
            "management_listen": "127.0.0.1:18080", "status": role("combined"),
        }))
        .unwrap();
        let error = without.validate().err().unwrap().to_string();
        assert!(error.contains("public_listen"), "{error}");
        let with: Config = serde_json::from_value(serde_json::json!({
            "management_listen": "127.0.0.1:18080", "public_listen": "127.0.0.1:18081",
            "status": role("combined"),
        }))
        .unwrap();
        assert_eq!(with.validate().unwrap().public, vec!["status"]);
        // A worker answers no wallet and leaves the public listener unused.
        let worker: Config = serde_json::from_value(serde_json::json!({
            "management_listen": "127.0.0.1:18080", "public_listen": "127.0.0.1:18081",
            "status": role("worker"),
        }))
        .unwrap();
        assert!(worker.validate().is_err());
        let collision: Config = serde_json::from_value(serde_json::json!({
            "management_listen": "127.0.0.1:18080", "public_listen": "127.0.0.1:18090",
            "status": role("combined"),
        }))
        .unwrap();
        assert!(collision.validate().is_err());
    }

    #[cfg(not(feature = "ironwood"))]
    #[test]
    fn registry_and_discovery_sections_require_the_compiled_product() {
        for section in ["registry", "discovery"] {
            let raw = serde_json::json!({"management_listen": "127.0.0.1:18080", section: {"enabled": false}});
            assert!(serde_json::from_value::<Config>(raw).is_err(), "{section}");
        }
    }

    #[cfg(feature = "ironwood")]
    #[test]
    fn registry_and_discovery_roles_validate_independently_and_with_remote_sync() {
        let reg = serde_json::json!({
            "state_dir": "/tmp/pir-qs-reg", "genesis_hash_hex": "11".repeat(32),
            "synchronization": {"publisher_origin": "https://publisher.example", "trusted_ca": "/etc/ca.pem"},
        });
        let disc = serde_json::json!({
            "state_dir": "/tmp/pir-qs-disc", "genesis_hash_hex": "11".repeat(32),
            "synchronization": {"publisher_origin": "https://publisher.example"},
        });
        assert!(serde_json::from_value::<Config>(serde_json::json!({
            "management_listen": "127.0.0.1:18080", "ironwood": {"enabled": false},
        }))
        .is_err());
        for (raw, expected) in [
            (
                serde_json::json!({"management_listen": "127.0.0.1:18080", "public_listen": "127.0.0.1:18081", "registry": {"enabled": true, "settings": reg}}),
                vec!["registry"],
            ),
            (
                serde_json::json!({"management_listen": "127.0.0.1:18080", "public_listen": "127.0.0.1:18081", "discovery": {"enabled": true, "settings": disc}}),
                vec!["discovery"],
            ),
            (
                serde_json::json!({"management_listen": "127.0.0.1:18080", "public_listen": "127.0.0.1:18081", "registry": {"enabled": true, "settings": reg}, "discovery": {"enabled": true, "settings": disc}}),
                vec!["registry", "discovery"],
            ),
        ] {
            let layout = serde_json::from_value::<Config>(raw)
                .unwrap()
                .validate()
                .unwrap();
            assert_eq!(layout.public, expected);
            assert_eq!(layout.products, expected);
        }
        // Reject missing public_listen and non-HTTPS publisher_origin.
        assert!(serde_json::from_value::<Config>(serde_json::json!({
            "management_listen": "127.0.0.1:18080", "registry": {"enabled": true, "settings": reg},
        }))
        .unwrap()
        .validate()
        .is_err());
        let mut http_origin = disc;
        http_origin["synchronization"]["publisher_origin"] =
            serde_json::json!("http://publisher.example");
        assert!(serde_json::from_value::<Config>(serde_json::json!({
            "management_listen": "127.0.0.1:18080", "public_listen": "127.0.0.1:18081",
            "discovery": {"enabled": true, "settings": http_origin},
        }))
        .unwrap()
        .validate()
        .is_err());
    }
}
