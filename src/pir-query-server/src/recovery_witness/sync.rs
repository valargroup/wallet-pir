//! Product hooks; envelope succession, transfers and authority belong to the
//! shared lifecycle. Cached material alone never opens serving admission.
use super::served::{Evaluator, Served, Table, View};
use super::Config;
use pir_pipeline::consumer::{ConsumerEngine, ConsumerPass, PeerHandover, PeerReservation};
use pir_publication::{AuthorityFloor, ObjectCache, ObjectReference, SourceBinding, ViewIdentity};
use pir_sync_manager::publication::{
    Envelope, EnvelopeConsumer, ObjectFetcher, PreparedCommit, PublicationAdapter, PublicationPlan,
    ViewRequirement,
};
use pir_sync_manager::Error;
use recovery_witness_shared::{
    self as distribution, names, protocol, Descriptor, Inventory, RowManifest, Subject,
};
use std::{collections::BTreeSet, sync::Arc};
use zakura_pir_query_server::recovery_witness::server::{Server, SetServer};
pub(super) type Lifecycle = ConsumerEngine<EnvelopeConsumer<Recovery>>;
pub(super) fn synchronization(
    pool: protocol::Pool,
    config: &Config,
    served: Arc<Served>,
) -> Result<Lifecycle, Error> {
    let owner = pir_pipeline::service::lock(&config.state_dir)?;
    let source = config.source(pool, true)?;
    let floor = AuthorityFloor::open(
        config.state_dir.join("authority-floor.json"),
        SourceBinding {
            publisher_origin: source.origin().to_string(),
            product_namespace: names(pool).provider.into(),
            chain: config.genesis,
        },
    )?;
    let cache = ObjectCache::open(config.state_dir.join("objects"))?;
    EnvelopeConsumer::open(
        Recovery {
            config: config.clone(),
            _owner: owner,
            served,
        },
        source,
        floor,
        cache,
    )
}
pub(super) struct Recovery {
    config: Config,
    _owner: std::fs::File,
    served: Arc<Served>,
}
pub(super) struct Candidate {
    inventory: Inventory,
    object: ObjectReference,
    id: ViewIdentity,
}
pub(super) struct Loaded {
    candidate: Candidate,
    view: View,
    reusable: bool,
}

impl PublicationAdapter for Recovery {
    type Descriptor = Descriptor;
    type AuthoritySubject = Subject;
    type InstalledView = ();
    type Candidate = Candidate;
    type Loaded = Loaded;
    type Report = Option<ViewIdentity>;

    fn phase_finished(&mut self, phase: &'static str, elapsed: std::time::Duration) {
        if phase == "fetch" {
            self.served.stats.lock().unwrap().fetch.record(elapsed);
        }
    }
    fn validate_envelope(&self, envelope: &Envelope<Self>) -> Result<(), Error> {
        if envelope.scope
            != distribution::scope(
                self.config.genesis,
                self.config.activation_height,
                self.served.pool,
            )
        {
            return Err("wrong recovery chain or activation".into());
        }
        if let Some(p) = envelope.publication.as_ref().filter(|_| envelope.eligible) {
            if p.descriptor.recovery_epoch != envelope.fence.recovery_epoch
                || p.descriptor.history_revision != envelope.fence.latest_withdrawal
            {
                return Err("recovery publication predates a withdrawal".into());
            }
        }
        Ok(())
    }
    fn fence_serving(
        &mut self,
    ) -> impl std::future::Future<Output = Vec<ViewIdentity>> + Send + 'static {
        let served = self.served.clone();
        async move { served.revoke() }
    }
    fn invalidate_views(
        &mut self,
        ids: Vec<ViewIdentity>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let served = self.served.clone();
        async move { served.invalidate(&ids) }
    }
    fn close_admission(&mut self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let served = self.served.clone();
        async move {
            served.revoke();
        }
    }
    async fn serving_subjects(&mut self, _: &Envelope<Self>) -> Vec<(ViewIdentity, Subject)> {
        self.served.subjects()
    }
    fn authority_batches(
        &self,
        subjects: Vec<(ViewIdentity, Subject)>,
    ) -> Vec<Vec<(ViewIdentity, Subject)>> {
        subjects.chunks(128).map(<[_]>::to_vec).collect()
    }
    async fn plan(
        &mut self,
        envelope: &Envelope<Self>,
        objects: &mut ObjectFetcher<'_>,
    ) -> Result<PublicationPlan<Candidate>, Error> {
        let reference = envelope
            .publication
            .as_ref()
            .ok_or("missing recovery publication")?;
        let id = ViewIdentity(reference.publication);
        if self.served.head().is_some_and(|v| v.id == id) {
            return Ok(PublicationPlan::Deferred);
        }
        let object = reference.inventory.clone();
        let inventory: Inventory = serde_json::from_slice(
            &objects
                .fetch_metadata(&object, distribution::METADATA_LIMIT)
                .await?,
        )?;
        let matches_network = match &self.config.network {
            Some(name) => name == &inventory.network,
            None => matches!(inventory.network.as_str(), "Mainnet" | "Testnet"),
        };
        if !matches_network {
            return Err("unexpected recovery network".into());
        }
        inventory.validate(self.config.activation_height, self.served.pool)?;
        if inventory.reference(object.clone()) != *reference {
            return Err("wrong recovery inventory".into());
        }
        Ok(PublicationPlan::Candidate {
            required_objects: inventory.objects(),
            identity: id,
            candidate: Candidate {
                inventory,
                object,
                id,
            },
        })
    }
    async fn load(
        &mut self,
        candidate: Candidate,
        objects: pir_publication::VerifiedObjects,
    ) -> Result<Loaded, Error> {
        let served = self.served.clone();
        let activation = self.config.activation_height;
        tokio::task::spawn_blocking(move || -> Result<Loaded, Error> {
            let inventory = &candidate.inventory;
            let bytes = objects.read(&inventory.head)?;
            let head = inventory.decode(&bytes, activation, served.pool)?;
            let table = if let Some(id) = protocol::expected_table(&head)? {
                let rows = inventory.rows.as_ref().ok_or("missing recovery rows")?;
                let last = served.prepared();
                let same = |t: &Arc<Table>| t.server.id() == id && t.rows == *rows;
                if let Some(previous) = served.table(&id).into_iter().chain(last.clone()).find(same)
                {
                    Some(previous)
                } else {
                    let manifest = inventory
                        .validate(activation, served.pool)?
                        .ok_or("missing recovery manifest")?;
                    let start = std::time::Instant::now();
                    let tables = rows.objects();
                    let server = match manifest {
                        RowManifest::Table(manifest) => {
                            Evaluator::Table(Server::new(protocol::Table {
                                manifest,
                                data: objects.read(&tables[0])?,
                            })?)
                        }
                        RowManifest::Set(manifest) => {
                            let earlier = last.as_ref().and_then(|table| match &table.server {
                                Evaluator::Set(set) => Some(set),
                                Evaluator::Table(_) => None,
                            });
                            Evaluator::Set(SetServer::new::<Error>(manifest, earlier, |table| {
                                Ok(objects.read(&tables[table])?)
                            })?)
                        }
                    };
                    served.stats.lock().unwrap().prepare.record(start.elapsed());
                    if server.id() != id {
                        return Err("recovery table ID differs from the head".into());
                    }
                    let table = Arc::new(Table {
                        rows: rows.clone(),
                        server,
                    });
                    served.keep_prepared(&table);
                    Some(table)
                }
            } else {
                None
            };
            let view = View {
                id: candidate.id,
                block: inventory.descriptor.block,
                notes: head.notes(),
                bytes: bytes.into(),
                table,
            };
            Ok(Loaded {
                candidate,
                view,
                reusable: true,
            })
        })
        .await?
    }
    async fn rebind(
        &mut self,
        envelope: &Envelope<Self>,
        mut loaded: Loaded,
        objects: &mut ObjectFetcher<'_>,
    ) -> Result<Loaded, Error> {
        if self.resumable_view(&loaded, envelope).is_none()
            || self.revalidate(envelope, &loaded).is_ok()
        {
            return Ok(loaded);
        }

        // The publisher advanced while the evaluator was being built. Recheck
        // the new inventory and fetch only the head if the rows are identical.
        loaded.reusable = false;
        let PublicationPlan::Candidate { candidate, .. } = self.plan(envelope, objects).await?
        else {
            return Ok(loaded);
        };
        let inventory = &candidate.inventory;
        if inventory.rows != loaded.candidate.inventory.rows
            || inventory.network != loaded.candidate.inventory.network
        {
            return Ok(loaded);
        }
        let bytes = objects
            .fetch_metadata(
                &inventory.head,
                protocol::max_head_bytes(self.served.pool) as u64,
            )
            .await?;
        let head = inventory.decode(&bytes, self.config.activation_height, self.served.pool)?;
        if protocol::expected_table(&head)? != loaded.view.table.as_ref().map(|t| t.server.id()) {
            return Err("replacement recovery head names a different table".into());
        }
        loaded.view = View {
            id: candidate.id,
            block: inventory.descriptor.block,
            notes: head.notes(),
            bytes: bytes.into(),
            table: loaded.view.table,
        };
        loaded.candidate = candidate;
        loaded.reusable = true;
        Ok(loaded)
    }
    fn resumable_view(&self, loaded: &Loaded, envelope: &Envelope<Self>) -> Option<ViewIdentity> {
        let previous = &loaded.candidate.inventory.descriptor;
        (loaded.reusable
            && envelope.eligible
            && envelope.publication.is_some()
            && previous.recovery_epoch == envelope.fence.recovery_epoch
            && previous.history_revision == envelope.fence.latest_withdrawal)
            .then_some(loaded.view.id)
    }
    fn revalidate(
        &self,
        envelope: &Envelope<Self>,
        loaded: &Loaded,
    ) -> Result<(ViewIdentity, Subject), Error> {
        let c = &loaded.candidate;
        if !envelope.eligible
            || envelope.publication.as_ref() != Some(&c.inventory.reference(c.object.clone()))
        {
            return Err("recovery publication changed during transfer".into());
        }
        Ok((c.id, loaded.view.block))
    }
    async fn reserve_candidate(&mut self, _: &Candidate) -> Result<PeerReservation, Error> {
        Ok(pir_pipeline::consumer::reservations::NoPeers.reserve())
    }
    async fn reserve_peer(&mut self, _: &Loaded) -> Result<PeerReservation, Error> {
        Ok(pir_pipeline::consumer::reservations::NoPeers.reserve())
    }
    fn view_objects(&self, loaded: &Loaded) -> BTreeSet<String> {
        std::iter::once(&loaded.candidate.object)
            .chain(loaded.candidate.inventory.objects().iter())
            .map(|object| object.sha256.clone())
            .collect()
    }
    async fn retained_views(&mut self) -> Vec<(ViewIdentity, ViewRequirement)> {
        self.served
            .subjects()
            .into_iter()
            .map(|(id, _)| (id, ViewRequirement::Serving))
            .collect()
    }
    fn prepare_commit(
        &mut self,
        loaded: Loaded,
    ) -> Result<(PreparedCommit<Self::Report>, ()), Error> {
        let root = self.config.state_dir.clone();
        let bytes = serde_json::to_vec(&loaded.candidate.object)?;
        let record = Box::new(move || {
            pir_control::durable::write_atomic(&root, "active.json", |f| f.write_all(&bytes))?;
            pir_control::durable::sync_dir(&root)
        });
        let served = self.served.clone();
        let install = Box::pin(async move {
            let id = loaded.view.id;
            served.publish(loaded.view);
            Ok(Some(id))
        });
        let served = self.served.clone();
        let revoke_after_failed_record = Box::pin(async move {
            served.revoke();
        });
        Ok((
            PreparedCommit {
                record,
                install,
                revoke_after_failed_record,
            },
            (),
        ))
    }
    fn installed(&mut self, _: ()) {}
    async fn serving_report(&mut self) -> Self::Report {
        self.served.head().map(|v| v.id)
    }
    async fn release_peer(&mut self, _: &Self::Report) -> PeerHandover {
        pir_pipeline::consumer::reservations::NoPeers.complete()
    }
    async fn pass_finished(&mut self, result: &Result<ConsumerPass<Self::Report>, Error>) {
        match result {
            Err(error) => tracing::warn!(%error, "Recovery publication synchronization failed"),
            Ok(ConsumerPass::Deferred { report }) => {
                tracing::debug!(serving = ?report, "Recovery publication pass deferred")
            }
            Ok(ConsumerPass::Committed { report, .. }) => {
                tracing::debug!(serving = ?report, "Recovery publication committed")
            }
        }
    }
}

#[cfg(test)]
mod tests;
