//! Publisher-only HTTPS distribution, with durable shared authority.
use crate::{
    BuiltTable, ChainObservation, Network, NodeClient, NoteTree, Shutdown, StoredBlock, hash,
};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use pir_publication::{
    AuthorityCheckRequest, AuthorityCheckResponse, AuthorityTransition, PublicationAuthority,
    PublishedObjectStore, SubjectAnswer,
};
use recovery_witness_shared::{
    Descriptor, Error, Inventory, METADATA_LIMIT, RETENTION, Rows, Subject, scope,
};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

#[derive(Clone)]
pub(super) struct Distribution {
    authority: Arc<Mutex<PublicationAuthority<Descriptor>>>,
    objects: Arc<PublishedObjectStore>,
    network: Network,
    rpc: NodeClient,
    pub metrics: Arc<Mutex<recovery_witness_shared::metrics::Metrics>>,
    blocked: Arc<Mutex<Option<Subject>>>,
}
impl Distribution {
    pub fn open(dir: PathBuf, network: Network, rpc: NodeClient) -> Result<Self, Error> {
        let root = dir.join("distribution");
        std::fs::create_dir_all(&root)?;
        let chain = network.chain();
        let authority = PublicationAuthority::open(
            root.join("authority.json"),
            scope(chain.genesis_hash(), chain.ironwood_activation()),
        )?;
        Ok(Self {
            authority: Arc::new(Mutex::new(authority)),
            objects: Arc::new(PublishedObjectStore::open(root.join("objects"))?),
            network,
            rpc,
            blocked: Arc::default(),
            metrics: Arc::default(),
        })
    }
    pub fn blocked_at(&self) -> Option<Subject> {
        *self.blocked.lock().unwrap()
    }
    pub fn target_height(&self, tip: u64) -> u64 {
        self.blocked_at().map_or(tip, |(height, _)| {
            tip.min(u64::from(height).saturating_sub(1))
        })
    }
    pub fn check_capacity(&self, block: Subject, notes: u64) -> Result<(), Error> {
        crate::check_size(notes).inspect_err(|_| {
            *self.blocked.lock().unwrap() = Some(block);
            tracing::error!(
                height = block.0,
                notes,
                "recovery ingestion stopped at tree capacity"
            );
        })
    }
    pub fn observe_hash(&self, height: u32, hash: [u8; 32]) {
        let mut blocked = self.blocked.lock().unwrap();
        if blocked.is_some_and(|(h, expected)| h == height && expected != hash) {
            *blocked = None;
        }
    }
    pub fn current_block(&self) -> Option<(u64, Subject)> {
        let lock = self.authority.lock().unwrap();
        let c = lock.current();
        c.publication
            .as_ref()
            .filter(|_| c.eligible)
            .map(|p| (c.sequence, p.descriptor.block))
    }
    pub fn descriptor(&self, b: &StoredBlock) -> Descriptor {
        let fence = self.authority.lock().unwrap().current().fence;
        Descriptor {
            block: (b.height, b.hash),
            history_revision: fence.latest_withdrawal,
            recovery_epoch: fence.recovery_epoch,
        }
    }
    pub fn check_network(&self, o: &ChainObservation) -> Result<(), Error> {
        if o.genesis != hash::display(&self.network.chain().genesis_hash()) {
            self.withdraw(None)?;
            return Err("recovery network changed".into());
        }
        Ok(())
    }
    pub fn withdraw(&self, sequence: Option<u64>) -> Result<(), Error> {
        let mut lock = self.authority.lock().unwrap();
        if sequence.is_none_or(|s| s == lock.current().sequence) {
            let live = lock.current().eligible;
            lock.apply(AuthorityTransition::Withdraw)?;
            if live {
                self.metrics.lock().unwrap().withdrawals += 1;
            }
        }
        Ok(())
    }
    pub fn operator(&self) -> Router {
        Router::new()
            .route("/operator/recovery-witness/v1/metrics", get(metrics))
            .with_state(self.clone())
    }
    pub fn router(&self) -> Router {
        Router::new()
            .route("/current", get(current))
            .route("/health", get(health))
            .route("/objects/:id", get(object))
            .route("/authority/check", post(authority_check))
            .with_state(self.clone())
    }
}
async fn metrics(State(s): State<Distribution>) -> Json<serde_json::Value> {
    let authority = s.authority.lock().unwrap();
    let current = authority.current();
    let block = current
        .publication
        .as_ref()
        .filter(|_| current.eligible)
        .map(|p| p.descriptor.block);
    let blocked = s.blocked_at().map(|b| b.0);
    let data = s.metrics.lock().unwrap().snapshot(block, blocked);
    Json(data)
}
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
// A stalled writer must fail the host probe without revoking a canonical head.
async fn health(State(s): State<Distribution>) -> Response {
    if let Some((height, _)) = s.blocked_at() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "error": "capacity_exceeded",
                "height": height,
                "max_notes": crate::LAYOUT.max_notes(),
            })),
        )
            .into_response();
    }
    if s.current_block().is_some() {
        StatusCode::OK.into_response()
    } else {
        StatusCode::SERVICE_UNAVAILABLE.into_response()
    }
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
    s.rpc
        .check_network(s.network.chain().genesis_hash())
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let mut answers = Vec::new();
    for &(height, expected) in &request.subjects {
        let actual = s
            .rpc
            .block_hash(height.into())
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        answers.push(SubjectAnswer {
            subject: (height, expected),
            still_authoritative: actual == expected,
        });
    }
    admit()?;
    Ok(Json(AuthorityCheckResponse {
        authority: request.authority,
        answers,
    }))
}

pub(super) struct Export<'a> {
    pub distribution: Distribution,
    pub descriptor: Descriptor,
    pub tree: &'a NoteTree,
    pub table: &'a mut Option<(BuiltTable, Rows)>,
    pub stop: Shutdown,
}

pub(super) struct Candidate {
    reference: pir_publication::PublicationReference<Descriptor>,
    objects: Vec<pir_publication::ObjectReference>,
}

impl Export<'_> {
    fn check_current(&self, current: &recovery_witness_shared::Current) -> Result<(), Error> {
        if self.stop.requested()
            || current.fence.latest_withdrawal != self.descriptor.history_revision
            || current.fence.recovery_epoch != self.descriptor.recovery_epoch
        {
            return Err("recovery build was withdrawn or stopped".into());
        }
        Ok(())
    }
}

impl pir_pipeline::publisher::Publication for Export<'_> {
    type Error = Error;
    type Material = Vec<u8>;
    type Stored = Inventory;
    type Verified = Inventory;
    type Candidate = Candidate;
    type Report = ();
    fn check(&self) -> Result<(), Error> {
        self.check_current(self.distribution.authority.lock().unwrap().current())
    }
    async fn build(&mut self) -> Result<Vec<u8>, Error> {
        let covered = self
            .table
            .as_ref()
            .map_or(0, |(t, _)| t.table().manifest.groups);
        if covered != self.tree.tree().full_groups() {
            let started = std::time::Instant::now();
            let rows = self.tree.rows().ok_or("missing recovery rows")?;
            let objects = self.distribution.objects.clone();
            *self.table = Some(
                tokio::task::spawn_blocking(move || -> Result<_, Error> {
                    let built = rows.build()?;
                    let rows = Rows {
                        manifest: built.table().manifest.encode()?,
                        data: objects.store(&built.table().data)?,
                    };
                    Ok((built, rows))
                })
                .await??,
            );
            self.distribution
                .metrics
                .lock()
                .unwrap()
                .build
                .record(started.elapsed());
        }
        let (height, hash) = self.descriptor.block;
        let head = self
            .tree
            .head(self.table.as_ref().map(|(t, _)| t), height, hash)?;
        Ok(head.encode(self.tree.network())?)
    }
    async fn store(&mut self, bytes: Vec<u8>) -> Result<Inventory, Error> {
        Ok(Inventory {
            descriptor: self.descriptor.clone(),
            network: self.tree.network().to_owned(),
            head: self.distribution.objects.store(&bytes)?,
            rows: self.table.as_ref().map(|(_, r)| r.clone()),
        })
    }
    async fn verify(&mut self, inventory: Inventory) -> Result<Inventory, Error> {
        inventory.validate(self.distribution.network.chain().ironwood_activation())?;
        Ok(inventory)
    }
    async fn assemble(&mut self, inventory: Inventory) -> Result<Candidate, Error> {
        let bytes = serde_json::to_vec(&inventory)?;
        if bytes.len() as u64 > METADATA_LIMIT {
            return Err("oversized recovery inventory".into());
        }
        let object = self.distribution.objects.store(&bytes)?;
        let reference = inventory.reference(object.clone());
        let mut objects = inventory.objects();
        objects.push(object);
        Ok(Candidate { reference, objects })
    }
    async fn recheck(&mut self, _: &mut Candidate) -> Result<(), Error> {
        let (height, hash) = self.descriptor.block;
        let rpc = &self.distribution.rpc;
        rpc.check_network(self.distribution.network.chain().genesis_hash())
            .await?;
        if rpc.block_hash(height.into()).await? != hash {
            return Err("recovery block changed during preparation".into());
        }
        Ok(())
    }
    async fn commit(self, candidate: Candidate) -> Result<(), Error> {
        let mut authority = self.distribution.authority.lock().unwrap();
        self.check_current(authority.current())?;
        let now = now_ms();
        self.distribution.objects.retain_replacement(
            candidate.objects,
            now.saturating_add(RETENTION.as_millis() as u64),
            now,
        )?;
        match authority.apply(AuthorityTransition::Publish(candidate.reference)) {
            Err(pir_publication::PublicationAuthorityError::RecoveryRequired) => {
                authority.apply(AuthorityTransition::Recover)?;
                return Err("recovery publication must be rebuilt after a failed write".into());
            }
            r => {
                r?;
            }
        }
        self.distribution.metrics.lock().unwrap().advance(
            self.tree.tree().notes(),
            self.table.as_ref().map_or(0, |(_, r)| r.data.bytes),
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_full_tree_stops_ingestion_but_preserves_the_approved_head() -> Result<(), Error> {
        use pir_publication::{ObjectReference, PublicationReference};
        let dir = tempfile::tempdir()?;
        let d = Distribution::open(
            dir.path().to_owned(),
            Network::Mainnet,
            NodeClient::new("http://127.0.0.1:1".into(), None)?,
        )?;
        let probe = || health(State(d.clone()));
        assert_eq!(probe().await.status(), StatusCode::SERVICE_UNAVAILABLE);
        let limit = crate::LAYOUT.max_notes();
        let last = StoredBlock {
            height: 3_428_143,
            hash: [3; 32],
            notes: limit,
        };
        d.check_capacity((last.height, last.hash), limit)?;
        let publication = PublicationReference::new(
            [1; 32],
            ObjectReference::for_bytes(b"inventory"),
            d.descriptor(&last),
        );
        d.authority
            .lock()
            .unwrap()
            .apply(AuthorityTransition::Publish(publication))?;
        let approved = d.current_block().unwrap();
        assert_eq!(probe().await.status(), StatusCode::OK);

        let height = last.height + 1;
        let tip = u64::from(height) + 10;
        assert!(d.check_capacity((height, [4; 32]), limit + 1).is_err());
        d.observe_hash(height, [4; 32]);
        assert_eq!(d.target_height(tip), u64::from(last.height));
        assert_eq!(d.current_block(), Some(approved));
        let sample = metrics(State(d.clone())).await.0;
        assert_eq!(sample["height"], last.height);
        assert_eq!(sample["capacity_exceeded_at"], height);
        let response = probe().await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), 1024).await?;
        let reason: serde_json::Value = serde_json::from_slice(&body)?;
        assert_eq!(reason["error"], "capacity_exceeded");
        assert_eq!(reason["height"], height);
        assert_eq!(reason["max_notes"], limit);

        // A branch replacing the rejected block can fit, even at the same height.
        d.observe_hash(height, [5; 32]);
        assert_eq!(d.target_height(tip), tip);
        d.check_capacity((height, [5; 32]), limit)?;
        assert_eq!(probe().await.status(), StatusCode::OK);
        d.withdraw(None)?;
        assert_eq!(probe().await.status(), StatusCode::SERVICE_UNAVAILABLE);
        Ok(())
    }

    #[test]
    fn an_old_build_cannot_restore_a_withdrawn_or_restarted_publication() {
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            Distribution::open(
                dir.path().to_owned(),
                Network::Mainnet,
                NodeClient::new("http://127.0.0.1:1".into(), None).unwrap(),
            )
            .unwrap()
        };
        let distribution = open();
        let last = StoredBlock {
            height: 3_428_143,
            hash: [3; 32],
            notes: 0,
        };
        let descriptor = distribution.descriptor(&last);
        let tree = NoteTree::new("Mainnet", crate::Pool::Ironwood).unwrap();
        let mut table = None;
        let build = Export {
            distribution: distribution.clone(),
            descriptor,
            tree: &tree,
            table: &mut table,
            stop: Shutdown::default(),
        };
        assert!(
            build
                .check_current(distribution.authority.lock().unwrap().current())
                .is_ok()
        );
        let wrong = ChainObservation {
            genesis: hash::display(&Network::Testnet.chain().genesis_hash()),
            tip: crate::block(&last),
            pass: 1,
        };
        assert!(distribution.check_network(&wrong).is_err());
        assert!(
            build
                .check_current(distribution.authority.lock().unwrap().current())
                .is_err()
        );
        let restarted = open();
        assert!(
            build
                .check_current(restarted.authority.lock().unwrap().current())
                .is_err()
        );
    }
}
