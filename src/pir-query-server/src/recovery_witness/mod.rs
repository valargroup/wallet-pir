//! Recovery serving from publisher-authorized immutable HTTPS objects.
mod served;
use served::Served;
mod routes;

mod sync;

use crate::{public::Slot, readiness::Readiness, Result};
use pir_pipeline::service::Shutdown;
use pir_sync_manager::HttpsSource;
use recovery_witness_shared::{names, protocol::Pool};
use serde::Deserialize;
use std::{path::PathBuf, sync::Arc, time::Duration};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub publisher: String,
    pub publisher_ca: Option<PathBuf>,
    pub state_dir: PathBuf,
    /// Required for custom networks. Legacy configurations accept the two built-in names.
    pub network: Option<String>,
    pub genesis: [u8; 32],
    /// The first block that can add a note to the pool of this section.
    pub activation_height: u32,
    #[serde(default = "poll")]
    pub poll_seconds: u64,
    #[serde(default = "download")]
    pub bootstrap_max_bytes: u64,
}
fn poll() -> u64 {
    5
}
fn download() -> u64 {
    64 << 30
}
impl Config {
    pub fn validate(&self, pool: Pool) -> Result<()> {
        self.source(pool, false)?;
        if !self.state_dir.is_absolute()
            || self.publisher_ca.as_ref().is_some_and(|p| !p.is_absolute())
        {
            return Err("Recovery paths must be absolute".into());
        }
        if self
            .network
            .as_deref()
            .is_some_and(|n| !recovery_witness_shared::valid_network(n))
            || self.poll_seconds == 0
            || self.poll_seconds > 3600
            || self.bootstrap_max_bytes == 0
            || self.activation_height == 0
            || self.genesis == [0; 32]
        {
            return Err("Recovery configuration limits are invalid".into());
        }
        Ok(())
    }
    /// Offline validation checks URL syntax without reading certificates or state.
    pub(crate) fn source(&self, pool: Pool, certificates: bool) -> Result<HttpsSource> {
        let roots = match self.publisher_ca.as_ref().filter(|_| certificates) {
            Some(path) => vec![reqwest::Certificate::from_pem(&std::fs::read(path)?)?],
            None => Vec::new(),
        };
        let prefix = names(pool).provider;
        HttpsSource::new(&self.publisher, prefix, self.bootstrap_max_bytes, &roots)
    }
}

pub async fn run(
    pool: Pool,
    config: Config,
    wallet: Slot,
    operator: Slot,
    readiness: Readiness,
    stop: Shutdown,
) -> Result<()> {
    config.validate(pool)?;
    let publications = Arc::new(Served::new(pool));
    let ready = publications.clone();
    readiness.register(move || {
        let active = ready.head().is_some();
        async move { active }
    });
    let lifecycle = sync::synchronization(pool, &config, publications.clone())?;
    let routes = routes::router(publications.clone());
    operator.install(routes.clone());
    wallet.install(routes);
    // A normal stop drains HTTP first. An error still fences admission and any
    // response that outlived its publisher authorization.
    struct Fence(Arc<Served>);
    impl Drop for Fence {
        fn drop(&mut self) {
            self.0.revoke();
        }
    }
    let _fence = Fence(publications);
    let result = pir_pipeline::consumer::polling::SyncManager::new(lifecycle)
        .with_success_interval(Duration::from_secs(config.poll_seconds))
        .run_until(stop.cancelled())
        .await;
    match result {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use serde_json::json;
    #[test]
    fn every_pool_is_configured_on_its_own() {
        let settings = |pool: &str| {
            json!({"enabled": true, "settings": {
                "state_dir": format!("/cache/{pool}"),
                "genesis": vec![1u8; 32],
                "activation_height": 419_200,
                "publisher": "https://publisher.test"
            }})
        };
        let mut value = json!({
            "management_listen": "127.0.0.1:8812",
            "public_listen": "127.0.0.1:8813",
            "recovery_witness_sapling": settings("sapling"),
            "recovery_witness_orchard": settings("orchard"),
        });
        let config: Config = serde_json::from_value(value.clone()).unwrap();
        let expected = ["recovery_witness_sapling", "recovery_witness_orchard"];
        assert_eq!(config.validate().unwrap().products, expected);
        value["recovery_witness_orchard"]["settings"]["state_dir"] = json!("/cache/sapling");
        let config: Config = serde_json::from_value(value).unwrap();
        assert!(config.validate().is_err());
    }
    #[test]
    fn the_deployed_old_pool_settings_are_accepted() {
        let config: Config = serde_json::from_str(include_str!(
            "../../../../tools/deploy/recovery-old-pools/query-server.example.json"
        ))
        .unwrap();
        let expected = ["recovery_witness_sapling", "recovery_witness_orchard"];
        assert_eq!(config.validate().unwrap().products, expected);
    }
    #[test]
    fn a_replica_uses_only_the_publisher_and_its_own_cache() {
        let mut value = json!({
            "management_listen": "127.0.0.1:8812",
            "public_listen": "127.0.0.1:8813",
            "recovery_witness": {"enabled": true, "settings": {
                "state_dir": "/cache/recovery",
                "genesis": vec![1u8; 32],
                "activation_height": 3_428_143,
                "publisher": "https://publisher.test"
            }}
        });
        let config: Config = serde_json::from_value(value.clone()).unwrap();
        config.validate().unwrap();
        value["recovery_witness"]["settings"]["rpc_url"] = json!("http://localhost");
        assert!(serde_json::from_value::<Config>(value).is_err());
    }
}
