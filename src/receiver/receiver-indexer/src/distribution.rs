//! Publisher-only HTTPS distribution, with durable shared authority.
use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use pir_publication::{
    AuthorityCheckRequest, AuthorityCheckResponse, AuthorityTransition, PublicationAuthority,
    PublishedObjectStore, SubjectAnswer,
};
use receiver_pir_server::{distribution::*, Publications};
use std::{
    collections::HashMap,
    path::{Path as FilePath, PathBuf},
    sync::{Arc, Mutex},
};
use zakura_pir_publisher::receiver::Table as _;
use zakura_server_chain::{Network, NodeClient};

/// Bounds total work across retained views, before any node lookups. Repeated
/// anchors share one lookup; a disproven view stops checking immediately.
const MAX_CHECK_ANCHORS: usize = 4096;

#[cfg(test)]
#[path = "../../../pir-query-server/tests/support/status_tls.rs"]
mod tls;

#[derive(Clone)]
pub struct Distribution {
    authority: Arc<Mutex<PublicationAuthority<Descriptor>>>,
    objects: Arc<PublishedObjectStore>,
    rpc: NodeClient,
    network: Network,
    data_dir: PathBuf,
    retention_ms: u64,
    exported: Arc<Mutex<HashMap<PathBuf, Exported>>>,
}
struct Exported {
    source: pir_publication::FileIdentity,
    object: pir_publication::FileIdentity,
    reference: pir_publication::ObjectReference,
    reusable: bool,
}
impl Distribution {
    /// Start in a new, withdrawn recovery epoch on mainnet before exporting any material.
    pub fn open(data_dir: PathBuf, rpc: NodeClient, retention_seconds: u64) -> Result<Self, Error> {
        Self::open_for_network(data_dir, rpc, retention_seconds, Network::Mainnet)
    }

    /// Start in a new, withdrawn recovery epoch for `network` before exporting any material.
    pub fn open_for_network(
        data_dir: PathBuf,
        rpc: NodeClient,
        retention_seconds: u64,
        network: Network,
    ) -> Result<Self, Error> {
        let root = data_dir.join("distribution");
        std::fs::create_dir_all(&root)?;
        Ok(Self {
            authority: Arc::new(Mutex::new(PublicationAuthority::open(
                root.join("authority.json"),
                scope(
                    network.genesis_hash(),
                    crate::blocks::ironwood_activation_for(network),
                ),
            )?)),
            objects: Arc::new(PublishedObjectStore::open(root.join("objects"))?),
            rpc,
            network,
            data_dir,
            retention_ms: retention_seconds
                .checked_mul(1000)
                .ok_or("Receiver retention overflow")?,
            exported: Arc::default(),
        })
    }
    pub fn router(&self) -> Router {
        Router::new()
            .route("/current", get(current))
            .route("/objects/:id", get(object))
            .route("/authority/check", post(authority_check))
            .with_state(self.clone())
    }
    /// Publish a negative envelope even if subsequent replacement work fails.
    pub fn withdraw(&self) -> Result<(), Error> {
        let mut authority = self.authority.lock().unwrap();
        // A failed write leaves current ineligible; another withdrawal retries
        // recovery, rather than silently considering that negative durable.
        authority.apply(AuthorityTransition::Withdraw)?;
        Ok(())
    }
    pub fn attach(&self, publications: &Publications) {
        let distribution = self.clone();
        publications.on_withdrawal(Arc::new(move || {
            if let Err(error) = distribution.withdraw() {
                tracing::error!(%error, "Receiver authority withdrawal is not durable");
            }
        }));
    }
    /// After a restart, publish the previous process's last inventory again
    /// under this process's recovery epoch, so query servers keep serving those
    /// tables while the first pass rebuilds them; the rebuilt export then finds
    /// them current. Only a publication of `history_revision` whose objects are
    /// all still retained and whose anchors are still canonical is restored, and
    /// query servers keep confirming those anchors through the authority check.
    /// Returns whether it published.
    pub async fn restore(
        &self,
        publications: &Publications,
        history_revision: u64,
    ) -> Result<bool, Error> {
        let epoch = publications.epoch();
        let (previous, recovery_epoch) = {
            let authority = self.authority.lock().unwrap();
            let current = authority.current();
            match current.publication.clone() {
                Some(previous)
                    if !current.eligible
                        && previous.descriptor.history_revision == history_revision
                        && previous.descriptor.recovery_epoch < current.fence.recovery_epoch =>
                {
                    (previous, current.fence.recovery_epoch)
                }
                _ => return Ok(false),
            }
        };
        let mut inventory: Inventory =
            serde_json::from_reader(self.objects.open_retained(&previous.inventory.sha256)?)?;
        inventory.recovery_epoch = recovery_epoch;
        inventory.validate(crate::blocks::ironwood_activation_for(self.network))?;
        for object in inventory.objects() {
            self.objects.open_retained(&object.sha256)?;
        }
        self.rpc.check_network(inventory.genesis).await?;
        for (height, expected) in inventory.anchors() {
            if self.rpc.block_hash(u64::from(height)).await? != expected {
                return Ok(false);
            }
        }
        let bytes = serde_json::to_vec(&inventory)?;
        let object = self.objects.store(&bytes)?;
        let reference = inventory.reference(object.clone());
        let mut objects = inventory.objects();
        objects.push(object);
        publications
            .in_epoch(epoch, || -> Result<bool, Error> {
                let mut authority = self.authority.lock().unwrap();
                let current = authority.current();
                // Another export or a withdrawal moved authority meanwhile.
                if current.eligible || current.fence.recovery_epoch != recovery_epoch {
                    return Ok(false);
                }
                let now = now_ms();
                self.objects.retain_replacement(
                    objects,
                    now.saturating_add(self.retention_ms),
                    now,
                )?;
                authority.apply(AuthorityTransition::Publish(reference))?;
                Ok(true)
            })
            .unwrap_or(Ok(false))
    }
    /// Export a pinned directory and independently advancing rolling hints.
    /// Objects never authorize themselves; the epoch guard protects final commit.
    pub async fn export<E: pir_pipeline::publisher::PublisherExecutor>(
        &self,
        publications: &Publications,
        executor: &E,
    ) -> Result<(), Error> {
        let epoch = publications.epoch();
        let directory = publications.live().first().cloned();
        let filters = publications.filter_window();
        if directory.is_none() && filters.is_none() {
            return Ok(());
        }
        let revision = publications.history_revision();
        if directory.is_none() && self.serves_tables(revision) {
            return Ok(());
        }
        let recovery_epoch = self
            .authority
            .lock()
            .unwrap()
            .current()
            .fence
            .recovery_epoch;
        let descriptor = Descriptor {
            history_revision: revision,
            directory: directory.as_ref().map(|d| d.id()),
            filters: filters.as_ref().map(|f| f.head().clone()),
            recovery_epoch,
        };
        {
            let authority = self.authority.lock().unwrap();
            if authority.current().eligible
                && authority
                    .current()
                    .publication
                    .as_ref()
                    // Recovery moves the epoch inside one process without new
                    // tables; only a restart, which starts withdrawn, needs one.
                    .is_some_and(|p| {
                        p.descriptor
                            == Descriptor {
                                recovery_epoch: p.descriptor.recovery_epoch,
                                ..descriptor.clone()
                            }
                    })
            {
                return Ok(());
            }
        }
        executor
            .publish(Export {
                distribution: self.clone(),
                publications: publications.clone(),
                epoch,
                directory,
                filters,
                revision,
                recovery_epoch,
            })
            .await
    }
    /// Whether the eligible publication serves tables of `revision`. A restarted
    /// process restores its previous tables before it has built its own, and an
    /// export without tables must not replace them meanwhile. Losing tables any
    /// other way revokes them, which withdraws that publication first.
    fn serves_tables(&self, revision: u64) -> bool {
        let authority = self.authority.lock().unwrap();
        let current = authority.current();
        current.eligible
            && current.publication.as_ref().is_some_and(|p| {
                p.descriptor.directory.is_some() && p.descriptor.history_revision == revision
            })
    }
    fn file(&self, path: &FilePath) -> Result<pir_publication::ObjectReference, Error> {
        let file = pir_publication::open_object_file(path, None)?;
        let started = std::time::SystemTime::now();
        let source = pir_publication::FileIdentity::capture(path, &file)?;
        let mut cache = self.exported.lock().unwrap();
        if let Some(prior) = cache
            .get(path)
            .filter(|prior| prior.reusable && prior.source == source)
        {
            let object_path = self
                .data_dir
                .join("distribution/objects")
                .join(&prior.reference.sha256);
            if let Ok(object) = pir_publication::open_object_file(&object_path, None) {
                if prior.object.check(&object_path, &object).is_ok() {
                    source.check(path, &file)?;
                    return Ok(prior.reference.clone());
                }
            }
        }
        let reference = self.objects.store_stream(&file)?;
        source.check(path, &file)?;
        let object_path = self
            .data_dir
            .join("distribution/objects")
            .join(&reference.sha256);
        let object_file = pir_publication::open_object_file(&object_path, None)?;
        let object = pir_publication::FileIdentity::capture(&object_path, &object_file)?;
        cache.insert(
            path.into(),
            Exported {
                source,
                object,
                reference: reference.clone(),
                reusable: source.settled_before(started) && object.settled_before(started),
            },
        );
        Ok(reference)
    }
    fn material(
        &self,
        directory: Option<Arc<receiver_pir_server::Publication>>,
        filters: Option<Arc<receiver_pir_server::blocks::BlockWindow>>,
        revision: u64,
        recovery_epoch: u64,
    ) -> Result<Inventory, Error> {
        let root = self.data_dir.join(crate::durable::TABLES_DIR);
        let directory = directory
            .map(|publication| -> Result<Directory, Error> {
                let mut segments = Vec::new();
                for segment in publication.segments() {
                    let named = segment.publication();
                    let d = format!("d-{}", hex::encode(named.directory.manifest.revision()?));
                    let c = format!("c-{}", hex::encode(named.companion.manifest.revision()?));
                    segments.push(Segment {
                        publication: named,
                        directory: self.file(&root.join(format!("{d}.rows")))?,
                        directory_public: self.file(&root.join(format!("{d}.public")))?,
                        choice: self.file(&root.join(format!("{d}.choice")))?,
                        companion: self.file(&root.join(format!("{c}.rows")))?,
                        companion_public: self.file(&root.join(format!("{c}.public")))?,
                    });
                }
                let filters = publication
                    .inventory()
                    .shards()
                    .iter()
                    .filter_map(|s| s.filter.as_ref())
                    .map(|filter| {
                        self.file(&root.join(format!("f-{}.filter", hex::encode(filter.digest))))
                    })
                    .collect::<Result<_, _>>()?;
                Ok(Directory {
                    head: publication.head().clone(),
                    shards: publication.inventory().shards().to_vec(),
                    segments,
                    filters,
                })
            })
            .transpose()?;
        let filters = filters
            .map(|window| -> Result<Filters, Error> {
                let ranges = window
                    .ranges()?
                    .iter()
                    .map(|bytes| self.objects.store(bytes))
                    .collect::<Result<_, _>>()?;
                Ok(Filters {
                    head: window.head().clone(),
                    ranges,
                    hashes: self.objects.store(window.hashes().as_flattened())?,
                })
            })
            .transpose()?;
        Ok(Inventory {
            genesis: self.network.genesis_hash(),
            history_revision: revision,
            directory,
            filters,
            recovery_epoch,
        })
    }
}
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
async fn current(State(s): State<Distribution>, headers: HeaderMap) -> Response {
    let envelope = s.authority.lock().unwrap().current().clone();
    let token = pir_publication::conditional_token(&envelope);
    let mut response = if headers.get("if-none-match").and_then(|v| v.to_str().ok()) == Some(&token)
    {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        Json(envelope).into_response()
    };
    response
        .headers_mut()
        .insert("etag", token.parse().unwrap());
    response
        .headers_mut()
        .insert("cache-control", "no-store".parse().unwrap());
    response
}
async fn object(
    State(s): State<Distribution>,
    Path(id): Path<String>,
) -> Result<Response, StatusCode> {
    let file = s
        .objects
        .open_retained(&id)
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(Body::from_stream(tokio_util::io::ReaderStream::new(
        tokio::fs::File::from_std(file),
    ))
    .into_response())
}
async fn authority_check(
    State(s): State<Distribution>,
    Json(request): Json<AuthorityCheckRequest<Subject>>,
) -> Result<Json<AuthorityCheckResponse<Subject>>, StatusCode> {
    let admit = || {
        request
            .admit(s.authority.lock().unwrap().current())
            .map_err(|refusal| match refusal {
                pir_publication::AuthorityCheckRefusal::MalformedRequest => StatusCode::BAD_REQUEST,
                pir_publication::AuthorityCheckRefusal::AuthorityAdvanced => StatusCode::CONFLICT,
            })
    };
    admit()?;
    let count = request.subjects.iter().try_fold(0usize, |count, subject| {
        if subject.is_empty() {
            return None;
        }
        count
            .checked_add(subject.len())
            .filter(|n| *n <= MAX_CHECK_ANCHORS)
    });
    if count.is_none() {
        return Err(StatusCode::BAD_REQUEST);
    }
    s.rpc
        .check_network(s.network.genesis_hash())
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let mut answers = Vec::new();
    let mut checked = HashMap::new();
    for subject in &request.subjects {
        let mut canonical = true;
        for &(height, expected) in subject {
            let actual = match checked.get(&height) {
                Some(hash) => *hash,
                None => {
                    let hash = s
                        .rpc
                        .block_hash(u64::from(height))
                        .await
                        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
                    checked.insert(height, hash);
                    hash
                }
            };
            if actual != expected {
                canonical = false;
                break;
            }
        }
        answers.push(SubjectAnswer {
            subject: subject.clone(),
            still_authoritative: canonical,
        });
    }
    admit()?;
    Ok(Json(AuthorityCheckResponse {
        authority: request.authority,
        answers,
    }))
}

struct Export {
    distribution: Distribution,
    publications: Publications,
    epoch: u64,
    directory: Option<Arc<receiver_pir_server::Publication>>,
    filters: Option<Arc<receiver_pir_server::blocks::BlockWindow>>,
    revision: u64,
    recovery_epoch: u64,
}
struct Candidate {
    inventory: Inventory,
    reference: pir_publication::PublicationReference<Descriptor>,
    objects: Vec<pir_publication::ObjectReference>,
}
impl pir_pipeline::publisher::Publication for Export {
    type Error = Error;
    type Material = Inventory;
    type Stored = Inventory;
    type Verified = Inventory;
    type Candidate = Candidate;
    type Report = ();
    fn check(&self) -> Result<(), Error> {
        if self.publications.epoch() != self.epoch {
            return Err("Receiver export invalidated during preparation".into());
        }
        Ok(())
    }
    async fn build(&mut self) -> Result<Inventory, Error> {
        let this = self.distribution.clone();
        let directory = self.directory.clone();
        let filters = self.filters.clone();
        let (revision, recovery_epoch) = (self.revision, self.recovery_epoch);
        tokio::task::spawn_blocking(move || {
            this.material(directory, filters, revision, recovery_epoch)
        })
        .await?
    }
    async fn store(&mut self, inventory: Inventory) -> Result<Inventory, Error> {
        Ok(inventory)
    }
    async fn verify(&mut self, inventory: Inventory) -> Result<Inventory, Error> {
        inventory.validate(crate::blocks::ironwood_activation_for(
            self.distribution.network,
        ))?;
        Ok(inventory)
    }
    async fn assemble(&mut self, inventory: Inventory) -> Result<Candidate, Error> {
        let bytes = serde_json::to_vec(&inventory)?;
        if bytes.len() as u64 > METADATA_LIMIT {
            return Err("Receiver distribution metadata exceeds its bound".into());
        }
        let object = self.distribution.objects.store(&bytes)?;
        let reference = inventory.reference(object.clone());
        let mut objects = inventory.objects();
        objects.push(object);
        Ok(Candidate {
            inventory,
            reference,
            objects,
        })
    }
    async fn recheck(&mut self, candidate: &mut Candidate) -> Result<(), Error> {
        self.distribution
            .rpc
            .check_network(candidate.inventory.genesis)
            .await?;
        for (height, expected) in candidate.inventory.anchors() {
            if self.distribution.rpc.block_hash(u64::from(height)).await? != expected {
                self.publications.revoke();
                return Err("Receiver export anchor changed".into());
            }
        }
        Ok(())
    }
    async fn commit(self, candidate: Candidate) -> Result<(), Error> {
        self.publications
            .in_epoch(self.epoch, || -> Result<(), Error> {
                let mut authority = self.distribution.authority.lock().unwrap();
                let now = now_ms();
                self.distribution.objects.retain_replacement(
                    candidate.objects,
                    now.saturating_add(self.distribution.retention_ms),
                    now,
                )?;
                match authority.apply(AuthorityTransition::Publish(candidate.reference.clone())) {
                    Err(pir_publication::PublicationAuthorityError::RecoveryRequired) => {
                        // A previous write may have reached disk. Recover with
                        // a durable negative fence before granting authority.
                        authority.apply(AuthorityTransition::Recover)?;
                        authority.apply(AuthorityTransition::Publish(candidate.reference))?;
                    }
                    result => {
                        result?;
                    }
                }
                self.distribution
                    .exported
                    .lock()
                    .unwrap()
                    .retain(|_, exported| {
                        self.distribution
                            .objects
                            .open_retained(&exported.reference.sha256)
                            .is_ok()
                    });
                Ok(())
            })
            .ok_or("Receiver export invalidated during commit")?
    }
}

#[cfg(test)]
#[path = "distribution_tests.rs"]
mod tests;
