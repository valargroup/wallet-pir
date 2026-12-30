//! Shared HTTPS publisher synchronization primitives (`HttpsSource`, `ObjectFetcher`,
//! `ObjectCache`, and service-discovery preflight) reused by `enhance`, `registry`, and
//! `discovery`.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use pir_publication::{ObjectCache, ObjectReference, VerifiedObjectFile};
use pir_sync_manager::objects::{CorruptionPolicy, ObjectFetcher};
use pir_sync_manager::{Error, HttpsSource, Response};
use serde::{Deserialize, Serialize};

fn default_download_budget() -> u64 {
    512 << 20
}

fn default_cache_limit() -> u64 {
    1 << 30
}

/// Shared HTTPS publisher origin and transfer/cache budget settings.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PublisherOriginConfig {
    /// Explicit HTTPS origin of the publisher (`https://...`).
    pub publisher_origin: String,
    /// Optional absolute PEM path for a private trust root.
    pub trusted_ca: Option<PathBuf>,
    /// Bounds all response bodies in one pass, including refused responses.
    #[serde(default = "default_download_budget")]
    pub download_budget_bytes: u64,
    /// Bounds completed and partial cached objects together.
    #[serde(default = "default_cache_limit")]
    pub cache_limit_bytes: u64,
}

/// Builds an [`HttpsSource`] for `(origin, prefix, budget)` loading optional `trusted_ca`.
pub fn open_source(
    origin: &str,
    trusted_ca: Option<&Path>,
    prefix: &str,
    budget: u64,
) -> Result<HttpsSource, Error> {
    let roots = trusted_ca
        .map(|path| {
            reqwest::Certificate::from_pem(&fs::read(path)?)
                .map_err(|e| std::io::Error::other(e.to_string()))
        })
        .transpose()?
        .into_iter()
        .collect::<Vec<_>>();
    HttpsSource::new(origin, prefix, budget, &roots)
}

/// Checks publisher service discovery before opening product state.
pub async fn discover_origin(
    origin: &str,
    trusted_ca: Option<&Path>,
    prefix: &str,
) -> Result<(), Error> {
    open_source(origin, trusted_ca, prefix, 0)?
        .discover()
        .await?;
    Ok(())
}

/// Offline validation of origin URL, absolute `trusted_ca`, and transfer/cache budgets.
pub fn validate_origin(
    origin: &str,
    trusted_ca: Option<&Path>,
    prefix: &str,
    download_budget_bytes: u64,
    cache_limit_bytes: u64,
    min_budget: u64,
    min_cache: u64,
) -> Result<(), Error> {
    if download_budget_bytes < min_budget || cache_limit_bytes < min_cache {
        return Err("transfer and cache budgets are too small".into());
    }
    if trusted_ca.is_some_and(|path| !path.is_absolute()) {
        return Err("trusted CA path must be absolute".into());
    }
    HttpsSource::new(origin, prefix, download_budget_bytes, &[]).map(drop)
}

/// Stateful HTTPS publisher transport + SHA-256-verified object cache shared across products.
pub struct RemoteObjectClient {
    source: HttpsSource,
    cache: ObjectCache,
    cache_limit: u64,
}

impl RemoteObjectClient {
    /// Opens `cache_dir` and binds an [`HttpsSource`] for `prefix`.
    pub fn open(
        cache_dir: PathBuf,
        origin: &str,
        trusted_ca: Option<&Path>,
        prefix: &str,
        download_budget_bytes: u64,
        cache_limit_bytes: u64,
    ) -> Result<Self, Error> {
        Ok(Self {
            source: open_source(origin, trusted_ca, prefix, download_budget_bytes)?,
            cache: ObjectCache::open(cache_dir)?,
            cache_limit: cache_limit_bytes,
        })
    }

    /// Runs service discovery and resets the per-pass download budget.
    pub async fn begin(&mut self) -> Result<(), Error> {
        self.source.discover().await?;
        self.source.reset_budget();
        Ok(())
    }

    /// Sends a bounded GET (`body = None`) or POST JSON (`body = Some`) request.
    pub async fn request(
        &mut self,
        suffix: &str,
        conditional: Option<&str>,
        body: Option<Vec<u8>>,
    ) -> Result<Response<'_>, Error> {
        match body {
            Some(body) => self.source.post_json(suffix, body).await,
            None => self.source.request(suffix, conditional).await,
        }
    }

    /// Downloads (if uncached) and SHA-256-verifies `object` under the cache budget.
    pub async fn fetch_object(
        &mut self,
        object: &ObjectReference,
    ) -> Result<VerifiedObjectFile, Error> {
        ObjectFetcher::new(&mut self.source, &self.cache)
            .with_corruption(CorruptionPolicy::ReplaceFile)
            .with_cache_limit(self.cache_limit)
            .fetch(object)
            .await
            .map(|fetched| fetched.file)
    }

    /// Removes cached objects outside `keep` and checks the remaining occupied bytes.
    pub fn collect(&self, keep: &BTreeSet<String>) -> Result<(), Error> {
        self.cache.collect_unreferenced(keep)?;
        if self.cache.occupied_bytes()? > self.cache_limit {
            return Err("artifact cache capacity reached".into());
        }
        Ok(())
    }
}
