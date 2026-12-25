//! The object store through the real controller path: what successive
//! publications hash, what a restart after an interrupted cycle keeps, and
//! what candidate collection may remove.
use super::*;
use std::collections::BTreeSet;
use std::os::unix::fs::MetadataExt;
use transparent_shared::history::shardset::OBJECT_STORE;
use transparent_shared::publication::Kind;

impl Follow {
    /// Mines `blocks` more blocks and brings the journal to the new tip.
    async fn advance(&self, authority: &Authority, blocks: usize) {
        let tip = {
            let mut chain = self.chain.write().unwrap();
            let tag = 100 + chain.len() as u8;
            extend(&mut chain, blocks, tag);
            chain.len() as u64 - 1
        };
        let (notify, _) = tokio::sync::watch::channel(0);
        ingest_once(
            &self.config,
            &self.client,
            &self.store,
            authority,
            &mut OutputCache::new(100),
            &notify,
        )
        .await
        .unwrap();
        assert_eq!(self.store.lock().await.covered_through(), Some(tip));
    }

    /// One publication cycle of the real controller, then candidate
    /// collection as the service loop runs it. Returns the cycle record.
    async fn cycle(&self, authority: &Authority) -> serde_json::Value {
        publish_follow(&self.config, &self.client, &self.store, authority)
            .await
            .unwrap();
        collect_candidates(&self.config, authority).unwrap();
        authority.0.status.read().unwrap()["last_cycle"].clone()
    }

    /// A process started now, as startup leaves it before its first cycle:
    /// the saved active publication (or the initial one), served from its
    /// completion evidence and held for background validation when that
    /// restores, and no verification evidence in memory. Returns whether it
    /// restored.
    fn restart(&self) -> (Authority, bool) {
        let authority = self.authority(Default::default());
        if !self.config.publication_root.join("active.json").exists() {
            return (authority, false);
        }
        let restore = restore_public(&self.config, &authority.0.active.read().unwrap()).unwrap();
        let Restore::Restored(found) = restore else {
            return (authority, false);
        };
        if let Some(preparation) =
            restore_preparation(&self.config, &authority.0.active.read().unwrap(), &found)
        {
            *authority.0.prepared_set.lock().unwrap() = Some(preparation.tables);
            *authority.0.checked_runtimes.lock().unwrap() = preparation.runtimes;
        }
        let transparent_shared::publication::Restored {
            finalized,
            validation,
        } = *found;
        let publication = authority.0.active.read().unwrap().publication.clone();
        let mut public = read_public(publication.directory.clone()).unwrap();
        public.distribution = Some(finalized.clone());
        *authority.0.active.write().unwrap() = Arc::new(public);
        // No validator runs here: the job stays pending, holding its input.
        authority
            .0
            .validation
            .submit(crate::history::validator::Job {
                identity: crate::history::validator::Identity {
                    directory: publication.directory,
                    map_sha256: publication.map_sha256,
                    inventory_sha256: finalized.sha256().to_string(),
                    height: publication.height,
                    hash: publication.hash,
                    epoch: 0,
                },
                inventory: finalized.inventory().clone(),
                validation,
            });
        (authority, true)
    }
}

/// The stored file a candidate entry links, and what identifies its inode.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Object {
    path: PathBuf,
    stamp: (u64, i64, i64),
    bytes: u64,
}

fn object(link: &Path) -> Object {
    assert!(
        std::fs::symlink_metadata(link)
            .unwrap()
            .file_type()
            .is_symlink(),
        "{} is a store link",
        link.display()
    );
    let path = std::fs::canonicalize(link).unwrap();
    assert_eq!(
        path.parent().unwrap().file_name().unwrap(),
        OBJECT_STORE,
        "{} links into the store",
        link.display()
    );
    let meta = std::fs::metadata(&path).unwrap();
    Object {
        path,
        stamp: (meta.ino(), meta.ctime(), meta.ctime_nsec()),
        bytes: meta.len(),
    }
}

/// Every table segment link of every revision of `directory`, which the
/// controller's load verifies, by revision and file, and every runtime link
/// beside them.
fn links(directory: &Path) -> (BTreeMap<String, Object>, BTreeMap<String, Object>) {
    let mut tables = BTreeMap::new();
    let mut runtimes = BTreeMap::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if entry.file_type().unwrap().is_dir() {
            for file in std::fs::read_dir(entry.path()).unwrap() {
                let file = file.unwrap();
                if file.file_type().unwrap().is_symlink() {
                    let file_name = file.file_name().into_string().unwrap();
                    tables.insert(format!("{name}/{file_name}"), object(&file.path()));
                }
            }
        } else if name.ends_with(".runtime") {
            runtimes.insert(name, object(&entry.path()));
        }
    }
    (tables, runtimes)
}

/// Every link of `directory` resolves to a stored object holding exactly
/// the bytes its name, the SHA-256 of its bytes, promises.
#[cfg(feature = "qualification-tests")]
fn assert_complete(directory: &Path) {
    let (tables, runtimes) = links(directory);
    assert!(!tables.is_empty() && !runtimes.is_empty());
    for object in tables.values().chain(runtimes.values()) {
        assert_eq!(
            transparent_shared::publication::digest(&std::fs::read(&object.path).unwrap()),
            object.path.file_name().unwrap().to_str().unwrap(),
            "{} holds its named bytes",
            object.path.display()
        );
    }
}

fn counter(cycle: &serde_json::Value, path: &[&str]) -> u64 {
    let mut value = &cycle["storage"];
    for key in path {
        value = &value[key];
    }
    value
        .as_u64()
        .unwrap_or_else(|| panic!("{path:?} in {cycle}"))
}

/// What one cycle left linked: every revision's tables by path, every
/// runtime beside them, and the runtimes its inventory lists.
#[cfg(feature = "qualification-tests")]
struct Linked {
    tables: BTreeMap<String, Object>,
    runtimes: BTreeMap<String, Object>,
    listed: BTreeMap<String, Object>,
}

#[cfg(feature = "qualification-tests")]
impl Linked {
    /// Whether `object` is one of these tables or runtimes, unchanged.
    fn holds(&self, object: &Object) -> bool {
        self.tables
            .values()
            .chain(self.runtimes.values())
            .any(|o| o == object)
    }
}

/// Successive real publications read each stored table and runtime only
/// while it is new. The counters are exact. A file's evidence vouches for
/// it only once it has settled, so the load verifies again a revision's
/// table first seen, or stored, in the last cycle, and takes over every
/// other one; the inventory hashes only tables stored in this cycle and
/// runtimes new to it or stored in the last one, and lists the rest from
/// that evidence; a runtime the last inventory listed is not loaded and
/// self-checked again; and storing hashes only objects new to the store.
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn successive_publications_hash_only_new_objects() {
    let follow = follow_fixture().await;
    let authority = follow.authority(Default::default());
    let mut history: Vec<Linked> = Vec::new();
    let mut store_before = BTreeMap::new();
    for cycle in 0..3usize {
        if cycle == 0 {
            follow.ingest(&authority).await;
        } else {
            // Let every object written so far settle before the next read.
            std::thread::sleep(std::time::Duration::from_millis(1100));
            follow.advance(&authority, 1).await;
        }
        let record = follow.cycle(&authority).await;
        let active = authority.0.active.read().unwrap().clone();
        assert_eq!(active.publication.height, 4 + cycle as u64);
        let directory = &active.publication.directory;
        assert_complete(directory);
        let (tables, runtimes) = links(directory);
        let inventory = active.distribution.as_ref().unwrap().inventory().clone();
        // Retained revisions keep their runtimes beside the candidate; the
        // inventory lists those of the map's current revisions.
        let listed: BTreeMap<_, _> = inventory
            .artifacts
            .iter()
            .filter(|a| matches!(a.kind, Kind::RecentRuntime | Kind::ArchiveRuntime))
            .map(|a| (a.path.clone(), runtimes[&a.path].clone()))
            .collect();
        assert!(!listed.is_empty());
        let now = Linked {
            tables,
            runtimes,
            listed,
        };
        let last = cycle.checked_sub(1).map(|k| &history[k]);
        let before_last = cycle.checked_sub(2).map(|k| &history[k]);

        // Storing hashed exactly the objects new to the store, once each.
        let store = config_store(&follow.config);
        let new = |objects: &BTreeMap<String, Object>| -> BTreeMap<String, u64> {
            objects
                .values()
                .filter(|o| !store_before.contains_key(&name_of(o)))
                .map(|o| (name_of(o), o.bytes))
                .collect()
        };
        let (new_tables, new_runtimes) = (new(&now.tables), new(&now.runtimes));
        assert_eq!(
            counter(&record, &["segments", "installed"]),
            new_tables.len() as u64,
            "cycle {cycle}: {record}"
        );
        assert_eq!(
            counter(&record, &["segments", "bytes_hashed"]),
            new_tables.values().sum::<u64>(),
            "cycle {cycle}: {record}"
        );
        assert_eq!(
            counter(&record, &["runtimes", "installed"]),
            new_runtimes.len() as u64,
            "cycle {cycle}: {record}"
        );

        // The load took over every table its revision held last cycle as
        // the same object, settled before that cycle read it.
        let reused_tables: u64 = now
            .tables
            .iter()
            .filter(|(path, o)| {
                last.is_some_and(|l| l.tables.get(*path) == Some(o))
                    && before_last.is_some_and(|b| b.holds(o))
            })
            .map(|(_, o)| o.bytes)
            .sum();
        let all_tables: u64 = now.tables.values().map(|o| o.bytes).sum();
        assert_eq!(
            counter(&record, &["verification", "bytes_reused"]),
            reused_tables,
            "cycle {cycle}: {record}"
        );
        assert_eq!(
            counter(&record, &["verification", "bytes_hashed"]),
            all_tables - reused_tables,
            "cycle {cycle}: {record}"
        );

        // A runtime the last inventory listed as the same bytes is not
        // loaded and self-checked again.
        let checked_again = now
            .listed
            .iter()
            .filter(|(name, o)| {
                last.and_then(|l| l.listed.get(*name)).map(name_of) != Some(name_of(o))
            })
            .count() as u64;
        assert_eq!(
            counter(&record, &["inventory", "runtimes_loaded"]),
            checked_again,
            "cycle {cycle}: {record}"
        );
        assert_eq!(
            counter(&record, &["inventory", "runtimes_reused"]),
            now.listed.len() as u64 - checked_again,
            "cycle {cycle}: {record}"
        );

        // The inventory listed from evidence every table already stored
        // before this cycle, and every runtime the last inventory listed as
        // the same object, settled before it was read; it hashed the rest
        // and the local metadata.
        let mut reused = 0;
        for artifact in &inventory.artifacts {
            let path = directory.join(&artifact.path);
            let link = std::fs::symlink_metadata(&path)
                .unwrap()
                .file_type()
                .is_symlink();
            assert_eq!(link, artifact.kind != Kind::Metadata, "{}", artifact.path);
            if !link {
                continue;
            }
            let o = object(&path);
            assert_eq!(o.bytes, artifact.bytes);
            let evidence = match artifact.kind {
                Kind::RecentRuntime | Kind::ArchiveRuntime => {
                    last.and_then(|l| l.listed.get(&artifact.path)) == Some(&o)
                        && before_last.is_some_and(|b| b.holds(&o))
                }
                _ => last.is_some_and(|l| l.holds(&o)),
            };
            if evidence {
                reused += artifact.bytes;
            }
        }
        let listed_bytes: u64 = inventory.artifacts.iter().map(|a| a.bytes).sum();
        assert_eq!(
            counter(&record, &["inventory", "bytes_reused"]),
            reused,
            "cycle {cycle}: {record}"
        );
        assert_eq!(
            counter(&record, &["inventory", "bytes_hashed"]),
            listed_bytes - reused,
            "cycle {cycle}: {record}"
        );
        if cycle == 2 {
            // By now unchanged tables are neither verified nor listed by
            // reading them again.
            assert!(reused_tables > 0 && reused > 0, "{record}");
        }
        history.push(now);
        store_before = store;
    }
    follow.server.abort();
}

fn name_of(object: &Object) -> String {
    object
        .path
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned()
}

/// The objects in the store beside `config`'s publications.
#[cfg(feature = "qualification-tests")]
fn config_store(config: &Config) -> BTreeMap<String, u64> {
    std::fs::read_dir(config.publication_root.join(OBJECT_STORE))
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().into_string().unwrap(),
                e.metadata().unwrap().len(),
            )
        })
        .collect()
}

/// The candidate directories under the publication root.
#[cfg(feature = "qualification-tests")]
fn candidates(config: &Config) -> std::collections::BTreeSet<PathBuf> {
    std::fs::read_dir(&config.publication_root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.is_dir()
                && p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("candidate-")
        })
        .collect()
}

/// Where a test interrupts the publication of the next height, standing in
/// for a process that dies there.
#[cfg(feature = "qualification-tests")]
#[derive(Clone, Copy, Debug, PartialEq)]
enum Interrupt {
    /// While storing the candidate, just before its first new object is
    /// installed.
    BeforeInstall,
    /// Once the candidate is stored and its inventory prepared, before
    /// activation writes its completion evidence.
    BeforeCompletion,
    /// A durable preparation or completion write refused activation.
    PreparationWrite,
    CompletionWrite,
    /// Once activation wrote the candidate's completion evidence and
    /// `activation.json`, before the active pointer moves.
    AfterActivationIntent,
    /// A service stop requested at that same point, which activation
    /// observes before moving the active pointer.
    ShutdownAfterActivationIntent,
}

/// A publication interrupted at `interrupt` leaves complete durable state: the
/// saved active publication still has every object it links, and so does an
/// activation's pending candidate. Collection after the restart removes none
/// of them. The restarted process publishes the same height again, finding
/// the interrupted cycle's objects already stored. Only the completed active
/// predecessor supplies reusable preparation; incomplete candidates do not.
#[cfg(feature = "qualification-tests")]
async fn interrupted_publication_restarts_from_complete_state(interrupt: Interrupt) {
    let follow = follow_fixture().await;
    let config = &follow.config;
    let first = follow.authority(Default::default());
    follow.ingest(&first).await;
    follow.cycle(&first).await;
    let active = first.0.active.read().unwrap().publication.clone();
    assert_eq!(active.height, 4);
    // Let completed objects settle before interrupting their successor.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    follow.advance(&first, 1).await;
    let before = candidates(config);
    match interrupt {
        Interrupt::BeforeInstall => {
            crate::history::store::INTERRUPT_INSTALL
                .lock()
                .unwrap()
                .insert(config.publication_root.clone());
            let error = publish_follow(config, &follow.client, &follow.store, &first)
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains("interrupted before installing"), "{error}");
        }
        Interrupt::BeforeCompletion => {
            let Input::Work(work) = acquire_history(config, &follow.client, &follow.store, &first)
                .await
                .unwrap()
            else {
                panic!("new durable work expected");
            };
            let Input::Work(ready) = prepare_follow(config, &follow.client, &first, work)
                .await
                .unwrap()
            else {
                panic!("a prepared candidate expected");
            };
            drop(ready);
        }
        Interrupt::PreparationWrite | Interrupt::CompletionWrite => {
            let Input::Work(work) = acquire_history(config, &follow.client, &follow.store, &first)
                .await
                .unwrap()
            else {
                panic!("new durable work expected")
            };
            let Input::Work(ready) = prepare_follow(config, &follow.client, &first, work)
                .await
                .unwrap()
            else {
                panic!("a prepared candidate expected")
            };
            let filename = if interrupt == Interrupt::PreparationWrite {
                transparent_shared::publication::PREPARATION_FILE
            } else {
                transparent_shared::publication::RESTORE_FILE
            };
            let path = ready
                .candidate()
                .candidate
                .publication
                .directory
                .join(filename);
            let _writer = pir_publication::records::test_support::record_writer(&path, |_, _| {
                Err(std::io::Error::other(
                    "interrupted durable preparation write",
                ))
            });
            let error = ready.commit().await.unwrap_err();
            assert!(error
                .to_string()
                .contains("interrupted durable preparation write"));
        }
        Interrupt::AfterActivationIntent => {
            super::super::INTERRUPT_AFTER_INTENT
                .lock()
                .unwrap()
                .insert(config.publication_root.clone());
            let error = publish_follow(config, &follow.client, &follow.store, &first)
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains("interrupted after writing"), "{error}");
        }
        Interrupt::ShutdownAfterActivationIntent => {
            super::super::SHUTDOWN_AFTER_INTENT
                .lock()
                .unwrap()
                .insert(config.publication_root.clone());
            let error = publish_follow(config, &follow.client, &follow.store, &first)
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains("finalization stopped"), "{error}");
        }
    }
    drop(first);
    let interrupted: Vec<_> = candidates(config).difference(&before).cloned().collect();
    assert_eq!(interrupted.len(), 1, "{interrupted:?}");
    let interrupted = &interrupted[0];

    // The durable state a restart finds.
    let saved: ActivePublication = serde_json::from_slice(
        &std::fs::read(config.publication_root.join("active.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(saved.directory, active.directory);
    let intent = config.publication_root.join("activation.json");
    let completion = interrupted.join(transparent_shared::publication::RESTORE_FILE);
    if interrupt == Interrupt::AfterActivationIntent {
        let pending: ActivePublication =
            serde_json::from_slice(&std::fs::read(&intent).unwrap()).unwrap();
        assert_eq!(&pending.directory, interrupted);
        assert!(completion.exists());
    } else if interrupt == Interrupt::ShutdownAfterActivationIntent {
        // The stop withdrew the intent; the candidate's evidence is unused.
        assert!(!intent.exists() && completion.exists());
    } else {
        assert!(!intent.exists() && !completion.exists());
    }
    let (restarted, restored) = follow.restart();
    // Unresolved activation intent is never restored cheaply.
    assert_eq!(restored, interrupt != Interrupt::AfterActivationIntent);
    let pending = intent.exists().then_some(interrupted);
    collect_candidates(config, &restarted).unwrap();
    for directory in std::iter::once(&active.directory).chain(pending) {
        assert_complete(directory);
    }

    let record = follow.cycle(&restarted).await;
    let now = restarted.0.active.read().unwrap().publication.clone();
    assert_eq!(now.height, 5);
    assert_ne!(&now.directory, interrupted);
    assert_complete(&now.directory);
    assert!(!intent.exists(), "the restart resolved the intent");
    // It found the interrupted cycle's work stored...
    let found = counter(&record, &["segments", "shared"])
        + counter(&record, &["segments", "linked"])
        + counter(&record, &["runtimes", "shared"])
        + counter(&record, &["runtimes", "linked"]);
    assert!(found > 0, "{record}");
    if interrupt == Interrupt::BeforeInstall {
        // ...but not the object it never installed.
        assert!(
            counter(&record, &["segments", "installed"])
                + counter(&record, &["runtimes", "installed"])
                > 0,
            "{record}"
        );
    }
    let inventory = restarted
        .0
        .active
        .read()
        .unwrap()
        .distribution
        .clone()
        .unwrap();
    let runtime_count = inventory
        .inventory()
        .artifacts
        .iter()
        .filter(|a| matches!(a.kind, Kind::RecentRuntime | Kind::ArchiveRuntime))
        .count() as u64;
    assert_eq!(
        counter(&record, &["inventory", "runtimes_loaded"])
            + counter(&record, &["inventory", "runtimes_reused"]),
        runtime_count,
        "{record}"
    );
    if restored {
        // The completed predecessor remains reusable; interrupted new work
        // never supplies a preparation receipt for its incomplete candidate.
        assert!(
            counter(&record, &["verification", "bytes_reused"]) > 0,
            "{record}"
        );
    } else {
        // Unresolved activation intent still forces the ordinary recovery path.
        assert_eq!(
            counter(&record, &["verification", "bytes_reused"]),
            0,
            "{record}"
        );
        assert_eq!(
            counter(&record, &["inventory", "runtimes_reused"]),
            0,
            "{record}"
        );
    }
    follow.server.abort();
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn a_publication_interrupted_before_an_object_install_restarts_complete() {
    interrupted_publication_restarts_from_complete_state(Interrupt::BeforeInstall).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn a_publication_interrupted_before_completion_restarts_complete() {
    interrupted_publication_restarts_from_complete_state(Interrupt::BeforeCompletion).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn a_publication_interrupted_after_its_activation_intent_restarts_complete() {
    interrupted_publication_restarts_from_complete_state(Interrupt::AfterActivationIntent).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_after_the_activation_intent_restarts_cheaply() {
    interrupted_publication_restarts_from_complete_state(Interrupt::ShutdownAfterActivationIntent)
        .await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_preparation_record_write_preserves_the_completed_predecessor() {
    interrupted_publication_restarts_from_complete_state(Interrupt::PreparationWrite).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_completion_record_write_preserves_the_completed_predecessor() {
    interrupted_publication_restarts_from_complete_state(Interrupt::CompletionWrite).await;
}

/// Copies a candidate as links: symbolic links keep their targets and
/// files are hard-linked.
#[cfg(feature = "qualification-tests")]
fn copy_links(source: &Path, target: &Path) {
    std::fs::create_dir(target).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        let to = target.join(entry.file_name());
        if kind.is_symlink() {
            std::os::unix::fs::symlink(std::fs::read_link(entry.path()).unwrap(), to).unwrap();
        } else if kind.is_dir() {
            copy_links(&entry.path(), &to);
        } else {
            std::fs::hard_link(entry.path(), to).unwrap();
        }
    }
}

#[cfg(feature = "qualification-tests")]
/// Candidate collection never removes an object that the active
/// publication, an interrupted activation's pending candidate or a
/// publication held for validation links, even when newer unused candidates
/// push all three past the few it retains. It removes exactly what no
/// remaining publication links, and a reader holding a removed object open
/// still reads all of its bytes.
#[tokio::test(flavor = "multi_thread")]
async fn collection_keeps_every_object_an_active_pending_or_validating_publication_links() {
    use transparent_shared::publication::RESTORE_FILE;
    let follow = follow_fixture().await;
    let config = &follow.config;
    let authority = follow.authority(Default::default());
    follow.ingest(&authority).await;
    follow.cycle(&authority).await;
    let validating = authority.0.active.read().unwrap().clone();
    follow.advance(&authority, 1).await;
    follow.cycle(&authority).await;
    let active = authority
        .0
        .active
        .read()
        .unwrap()
        .publication
        .directory
        .clone();
    // The replaced publication is still validated, as after a restart.
    let Restore::Restored(found) = restore_public(config, &validating).unwrap() else {
        panic!("a completed publication restores");
    };
    assert!(validating.publication.directory.join(RESTORE_FILE).exists());
    authority
        .0
        .validation
        .submit(crate::history::validator::Job {
            identity: crate::history::validator::Identity {
                directory: validating.publication.directory.clone(),
                map_sha256: validating.publication.map_sha256.clone(),
                inventory_sha256: found.finalized.sha256().to_string(),
                height: validating.publication.height,
                hash: validating.publication.hash.clone(),
                epoch: 0,
            },
            inventory: found.finalized.inventory().clone(),
            validation: found.validation,
        });
    // The next candidate, prepared and named as activation intent by a
    // process that then died.
    follow.advance(&authority, 1).await;
    let Input::Work(work) = acquire_history(config, &follow.client, &follow.store, &authority)
        .await
        .unwrap()
    else {
        panic!("new durable work expected");
    };
    let Input::Work(ready) = prepare_follow(config, &follow.client, &authority, work)
        .await
        .unwrap()
    else {
        panic!("a prepared candidate expected");
    };
    let pending = ready.candidate().candidate.publication.clone();
    publication::write_atomic(
        &config.publication_root.join("activation.json"),
        &serde_json::to_vec(&pending).unwrap(),
    )
    .unwrap();
    // Four newer unused candidates. The oldest of them alone links an
    // object, which a reader holds open.
    let objects = config.publication_root.join(OBJECT_STORE);
    let held = b"bytes a response is still sending";
    let digest = transparent_shared::publication::digest(held);
    std::fs::write(objects.join(&digest), held).unwrap();
    let newer: Vec<_> = (0..4)
        .map(|i| config.publication_root.join(format!("candidate-newer-{i}")))
        .collect();
    for (i, directory) in newer.iter().enumerate() {
        copy_links(&active, directory);
        if i == 0 {
            std::os::unix::fs::symlink(
                Path::new("..").join(OBJECT_STORE).join(&digest),
                directory.join(format!("{digest}-{digest}.runtime")),
            )
            .unwrap();
        }
        std::fs::File::open(directory)
            .unwrap()
            .set_modified(
                std::time::SystemTime::now() + std::time::Duration::from_secs(10 * (i as u64 + 1)),
            )
            .unwrap();
    }
    let mut reader = std::fs::File::open(objects.join(&digest)).unwrap();

    collect_candidates(config, &authority).unwrap();
    assert!(!newer[0].exists(), "the oldest unused candidate is removed");
    assert!(newer[1..].iter().all(|d| d.exists()));
    assert!(!objects.join(&digest).exists(), "its object is removed");
    let mut read = Vec::new();
    std::io::Read::read_to_end(&mut reader, &mut read).unwrap();
    assert_eq!(read, held, "an open object keeps its bytes");
    for directory in [
        &validating.publication.directory,
        &active,
        &pending.directory,
    ] {
        assert!(directory.exists());
        assert_complete(directory);
    }
    // Exactly the objects a remaining publication links are kept.
    let mut linked = std::collections::BTreeSet::new();
    for directory in candidates(config) {
        let (tables, runtimes) = links(&directory);
        linked.extend(tables.values().chain(runtimes.values()).map(name_of));
    }
    assert_eq!(
        config_store(config)
            .into_keys()
            .collect::<std::collections::BTreeSet<_>>(),
        linked
    );
    follow.server.abort();
}

/// Empty process memory and unfinished background validation must not cause
/// another scan or self-check of unchanged, completed publisher objects.
async fn restart_with_pending_validation(bootstrap: bool) {
    let follow = follow_fixture_with_rows(true).await;
    let authority = follow.authority(Default::default());
    follow.ingest(&authority).await;
    follow.cycle(&authority).await;
    let old = authority.0.active.read().unwrap().clone();
    let previous = old.distribution.as_ref().unwrap().inventory();
    let objects: BTreeSet<_> = previous
        .artifacts
        .iter()
        .map(|a| (a.sha256.clone(), a.bytes))
        .collect();
    if bootstrap {
        std::fs::remove_file(
            old.publication
                .directory
                .join(transparent_shared::publication::PREPARATION_FILE),
        )
        .unwrap();
    }
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let (restarted, restored) = follow.restart();
    assert!(restored);
    assert!(
        restarted.0.prepared_set.lock().unwrap().is_some(),
        "bootstrap={bootstrap}"
    );
    assert!(
        !restarted.0.validation.held().is_empty(),
        "validation is still pending"
    );
    follow.advance(&restarted, 1).await;
    let record = follow.cycle(&restarted).await;
    let active = restarted.0.active.read().unwrap().clone();
    assert_eq!(active.publication.height, 5);
    let artifacts = &active.distribution.as_ref().unwrap().inventory().artifacts;
    let new_runtimes: Vec<_> = artifacts
        .iter()
        .filter(|a| {
            matches!(a.kind, Kind::RecentRuntime | Kind::ArchiveRuntime)
                && !objects.contains(&(a.sha256.clone(), a.bytes))
        })
        .collect();
    assert_eq!(
        counter(&record, &["inventory", "runtimes_loaded"]),
        new_runtimes.len() as u64,
        "{record}"
    );
    let expected_hashed: u64 = artifacts
        .iter()
        .filter(|a| a.kind == Kind::Metadata || !objects.contains(&(a.sha256.clone(), a.bytes)))
        .map(|a| a.bytes)
        .sum();
    assert_eq!(
        counter(&record, &["inventory", "bytes_hashed"]),
        expected_hashed,
        "{record}"
    );
    let (tables, _) = links(&active.publication.directory);
    let unprepared_table_bytes: u64 = tables
        .values()
        .filter(|object| !objects.contains(&(name_of(object), object.bytes)))
        .map(|object| object.bytes)
        .sum();
    assert_eq!(counter(&record, &["verification", "bytes_hashed"]), unprepared_table_bytes,
        "only changed tables or retained tables outside the completed inventory may be hashed: {record}");
    assert!(
        counter(&record, &["verification", "bytes_reused"]) > 0,
        "{record}"
    );
    assert!(!restarted.0.validation.held().is_empty());
    let status = restarted.0.status.read().unwrap();
    assert_eq!(status["integrity_validation"]["state"], "pending");
    assert_eq!(status["correctness_validation"]["state"], "pending");
    follow.server.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_reuses_completed_objects_before_background_validation() {
    restart_with_pending_validation(false).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_reuses_completed_objects_before_background_validation() {
    restart_with_pending_validation(true).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn invalid_preparation_records_do_not_bootstrap_over_their_errors() {
    let follow = follow_fixture().await;
    let authority = follow.authority(Default::default());
    follow.ingest(&authority).await;
    follow.cycle(&authority).await;
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let active = authority.0.active.read().unwrap().clone();
    let path = active
        .publication
        .directory
        .join(transparent_shared::publication::PREPARATION_FILE);
    let original = std::fs::read(&path).unwrap();
    for (field, value) in [
        (
            "semantics",
            serde_json::json!("unsupported preparation semantics"),
        ),
        ("completion_sha256", serde_json::json!("00".repeat(32))),
        ("files", serde_json::Value::Null),
    ] {
        let mut record: serde_json::Value = serde_json::from_slice(&original).unwrap();
        record[field] = value;
        std::fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
        let (restarted, restored) = follow.restart();
        assert!(
            restored,
            "invalid preparation does not invalidate valid completion"
        );
        assert!(
            restarted.0.prepared_set.lock().unwrap().is_none(),
            "invalid {field} must verify"
        );
    }
    std::fs::remove_file(path).unwrap();
    let (restarted, restored) = follow.restart();
    assert!(restored);
    assert!(
        restarted.0.prepared_set.lock().unwrap().is_some(),
        "only absence allows first adoption"
    );
    follow.server.abort();
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn replacement_and_changed_change_time_require_preparation_of_that_object() {
    use std::os::unix::fs::{FileExt, PermissionsExt};
    use transparent_shared::publication::{
        Finalized, RestoreRecord, PREPARATION_FILE, RESTORE_FILE,
    };
    let follow = follow_fixture().await;
    let authority = follow.authority(Default::default());
    follow.ingest(&authority).await;
    follow.cycle(&authority).await;
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let active = authority.0.active.read().unwrap().clone();
    let root = &active.publication.directory;
    let Restore::Restored(restored) = restore_public(&follow.config, &active).unwrap() else {
        panic!("completed")
    };
    let record: RestoreRecord =
        serde_json::from_slice(&std::fs::read(root.join(RESTORE_FILE)).unwrap()).unwrap();
    let saved = std::fs::read(root.join(PREPARATION_FILE)).unwrap();
    let runtime = restored
        .finalized
        .inventory()
        .artifacts
        .iter()
        .find(|a| a.kind == Kind::RecentRuntime)
        .unwrap();
    let physical = root.join(&runtime.path).canonicalize().unwrap();
    let bytes = std::fs::read(&physical).unwrap();
    let metadata: u64 = restored
        .finalized
        .inventory()
        .artifacts
        .iter()
        .filter(|a| a.kind == Kind::Metadata)
        .map(|a| a.bytes)
        .sum();
    // Replacing an inode with identical bytes still requires a hash and self-check.
    let next = physical.with_extension("replacement");
    std::fs::write(&next, &bytes).unwrap();
    std::fs::set_permissions(&next, std::fs::Permissions::from_mode(0o444)).unwrap();
    std::fs::rename(next, &physical).unwrap();
    let mut reuse = restored
        .publisher_preparation(&record, Some(&saved))
        .unwrap();
    Finalized::prepare_reusing(
        root,
        &reuse.tables,
        follow.config.recent_from,
        true,
        &mut reuse.runtimes,
    )
    .unwrap();
    assert_eq!(reuse.runtimes.loaded, 1);
    assert_eq!(reuse.runtimes.bytes_hashed, metadata + runtime.bytes);
    // A same-size write cannot hide by restoring the modification timestamp.
    let modified = std::fs::metadata(&physical).unwrap().modified().unwrap();
    std::fs::set_permissions(&physical, std::fs::Permissions::from_mode(0o644)).unwrap();
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&physical)
        .unwrap();
    file.write_all_at(&[bytes[64] ^ 1], 64).unwrap();
    file.set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    std::fs::set_permissions(&physical, std::fs::Permissions::from_mode(0o444)).unwrap();
    let mut reuse = restored
        .publisher_preparation(&record, Some(&saved))
        .unwrap();
    assert!(Finalized::prepare_reusing(
        root,
        &reuse.tables,
        follow.config.recent_from,
        true,
        &mut reuse.runtimes
    )
    .is_err());
    assert!(
        restored.finalized.preparation_record(root, &record).is_ok(),
        "bootstrap records metadata; background verification remains required"
    );
    follow.server.abort();
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn background_validation_keeps_completed_artifacts_across_successors() {
    use transparent_shared::publication::{
        CheckedRuntimes, CorrectnessError, IntegrityError, Verified,
    };
    let follow = follow_fixture_with_rows(true).await;
    let authority = follow.authority(Default::default());
    follow.ingest(&authority).await;
    follow.cycle(&authority).await;
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let initial = authority.0.active.read().unwrap().clone();
    let distribution = initial.distribution.as_ref().unwrap();
    let mut inventory = distribution.inventory().clone();
    let prefix = &initial.filters.map().shards[0].manifest_digest;
    let first_shard = inventory
        .artifacts
        .iter()
        .find(|a| {
            a.path.starts_with(prefix) && matches!(a.kind, Kind::RecentTable | Kind::ArchiveTable)
        })
        .unwrap()
        .clone();
    inventory
        .artifacts
        .sort_by_key(|a| a.path != first_shard.path);
    let mut known = Verified::default();
    let validation = distribution
        .validation(
            &initial.publication.directory,
            follow.config.recent_from,
            true,
        )
        .unwrap();
    let calls = std::cell::Cell::new(0u64);
    let first_reads = first_shard.bytes.div_ceil(1 << 20) + 1;
    let stopped = validation.integrity_continuing(&inventory, &mut known, &|| {
        let call = calls.get();
        calls.set(call + 1);
        call >= first_reads
    });
    assert!(matches!(stopped, Err(IntegrityError::Stopped)));
    known.retain_stored(&follow.config.publication_root);
    let (restarted, restored) = follow.restart();
    assert!(restored);
    follow.advance(&restarted, 1).await;
    follow.cycle(&restarted).await;
    let current = restarted.0.active.read().unwrap().clone();
    let distribution = current.distribution.as_ref().unwrap();
    let inventory = distribution.inventory();
    assert!(inventory
        .artifacts
        .iter()
        .any(|a| a.path == first_shard.path && a.sha256 == first_shard.sha256));
    let validation = distribution
        .validation(
            &current.publication.directory,
            follow.config.recent_from,
            true,
        )
        .unwrap();
    let verified = validation
        .integrity_continuing(inventory, &mut known, &|| false)
        .unwrap();
    let total: u64 = inventory.artifacts.iter().map(|a| a.bytes).sum();
    assert!(
        verified.hashed <= total - first_shard.bytes,
        "completed artifact was read again"
    );
    let mut checks = CheckedRuntimes::default();
    let memory = Arc::new(transparent_shared::runtime::memory::WorkMemory::default());
    let calls = std::cell::Cell::new(0);
    let stopped = validation.correctness_continuing(
        inventory,
        &verified,
        &memory,
        &|| {
            let call = calls.get();
            calls.set(call + 1);
            call >= 1
        },
        &mut checks,
    );
    assert!(matches!(stopped, Err(CorrectnessError::Stopped)));
    checks.retain_stored(&follow.config.publication_root);
    let completed = validation
        .correctness_continuing(inventory, &verified, &memory, &|| false, &mut checks)
        .unwrap();
    assert_eq!(
        completed.reused, 1,
        "completed runtime self-check must survive cancellation"
    );
    let mut foreign = inventory.clone();
    foreign.genesis_hash = "00".repeat(32);
    let mut other = known.clone();
    let verified_foreign = validation
        .integrity_continuing(&foreign, &mut other, &|| false)
        .unwrap();
    assert_eq!(
        verified_foreign.hashed, total,
        "changed chain context discards prior checks"
    );
    let mut other_checks = checks.clone();
    let foreign_checks = validation
        .correctness_continuing(
            &foreign,
            &verified_foreign,
            &memory,
            &|| false,
            &mut other_checks,
        )
        .unwrap();
    assert_eq!(
        foreign_checks.reused, 0,
        "runtime checks cannot cross semantic contexts"
    );
    for _ in 0..3 {
        follow.advance(&restarted, 1).await;
        follow.cycle(&restarted).await;
        let current = restarted.0.active.read().unwrap().clone();
        let distribution = current.distribution.as_ref().unwrap();
        let validation = distribution
            .validation(
                &current.publication.directory,
                follow.config.recent_from,
                true,
            )
            .unwrap();
        let verified = validation
            .integrity_continuing(distribution.inventory(), &mut known, &|| false)
            .unwrap();
        let total: u64 = distribution
            .inventory()
            .artifacts
            .iter()
            .map(|a| a.bytes)
            .sum();
        assert!(
            verified.hashed < total,
            "unchanged artifacts keep their completed hashes"
        );
        let checked = validation
            .correctness_continuing(
                distribution.inventory(),
                &verified,
                &memory,
                &|| false,
                &mut checks,
            )
            .unwrap();
        assert!(
            checked.reused > 0,
            "continuous publication cannot discard completed archive checks"
        );
    }
    // A later write invalidates even completed background hash evidence.
    let current = restarted.0.active.read().unwrap().clone();
    let distribution = current.distribution.as_ref().unwrap();
    let artifact = distribution
        .inventory()
        .artifacts
        .iter()
        .find(|a| a.path == first_shard.path)
        .unwrap();
    let physical = current
        .publication
        .directory
        .join(&artifact.path)
        .canonicalize()
        .unwrap();
    use std::os::unix::fs::{FileExt, PermissionsExt};
    std::fs::set_permissions(&physical, std::fs::Permissions::from_mode(0o644)).unwrap();
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&physical)
        .unwrap();
    let mut byte = [0];
    file.read_exact_at(&mut byte, 0).unwrap();
    file.write_all_at(&[byte[0] ^ 1], 0).unwrap();
    std::fs::set_permissions(&physical, std::fs::Permissions::from_mode(0o444)).unwrap();
    let validation = distribution
        .validation(
            &current.publication.directory,
            follow.config.recent_from,
            true,
        )
        .unwrap();
    assert!(
        matches!(
            validation.integrity_continuing(distribution.inventory(), &mut known, &|| false),
            Err(IntegrityError::Mismatch { .. })
        ),
        "completed hashes do not hide later corruption"
    );
    follow.server.abort();
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn an_external_initial_publication_activates_at_the_current_journal_height() {
    use transparent_shared::publication::{PREPARATION_FILE, RESTORE_FILE};
    let follow = follow_fixture_with_rows(true).await;
    follow.chain.write().unwrap().truncate(3);
    let authority = follow.authority(Default::default());
    authority.0.withdrawn.store(true, Ordering::Release);
    assert_eq!(follow.store.lock().await.covered_through(), Some(2));
    assert_ne!(
        follow.config.initial_publication.parent(),
        Some(follow.config.publication_root.as_path())
    );

    follow.cycle(&authority).await;
    assert!(!authority.0.withdrawn.load(Ordering::Acquire));
    let active = authority.0.active.read().unwrap().clone();
    assert_eq!(active.publication.height, 2);
    assert_eq!(
        active.publication.directory,
        follow.config.initial_publication
    );
    let saved: ActivePublication = serde_json::from_slice(
        &std::fs::read(follow.config.publication_root.join("active.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(saved.directory, follow.config.initial_publication);
    assert!(saved.directory.join(RESTORE_FILE).is_file());
    assert!(!saved.directory.join(PREPARATION_FILE).exists());
    assert!(!follow.config.publication_root.join(OBJECT_STORE).exists());
    let distribution = active.distribution.as_ref().unwrap();
    assert!(!distribution.requires_validation());
    assert_eq!(
        authority.0.status.read().unwrap()["integrity_validation"]["state"],
        "passed"
    );
    let Restore::Restored(restored) = restore_public(&follow.config, &active).unwrap() else {
        panic!("valid completion restores the external publication");
    };
    assert!(
        restored
            .finalized
            .check_prepared_files(&saved.directory)
            .is_err(),
        "restored metadata alone is not evidence of preparation in this process"
    );

    // Skipping the local receipt must not skip full verification on startup.
    let table = distribution
        .inventory()
        .artifacts
        .iter()
        .find(|a| matches!(a.kind, Kind::RecentTable | Kind::ArchiveTable))
        .unwrap();
    let path = saved.directory.join(&table.path);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[0] ^= 1;
    std::fs::write(path, bytes).unwrap();
    let restarted = follow.authority(Default::default());
    restarted.0.withdrawn.store(true, Ordering::Release);
    assert!(
        publish_follow(&follow.config, &follow.client, &follow.store, &restarted)
            .await
            .is_err()
    );
    assert!(restarted.0.withdrawn.load(Ordering::Acquire));
    follow.server.abort();
}

#[cfg(feature = "qualification-tests")]
async fn external_prepared_file_change_is_refused(kind: Kind, replace: bool) {
    let follow = follow_fixture_with_rows(true).await;
    follow.chain.write().unwrap().truncate(3);
    let authority = follow.authority(Default::default());
    authority.0.withdrawn.store(true, Ordering::Release);
    let Input::Work(work) =
        acquire_history(&follow.config, &follow.client, &follow.store, &authority)
            .await
            .unwrap()
    else {
        panic!("the withdrawn initial publication needs preparation");
    };
    let Input::Work(ready) = prepare_follow(&follow.config, &follow.client, &authority, work)
        .await
        .unwrap()
    else {
        panic!("a prepared external publication expected");
    };
    let candidate = &ready.candidate().candidate;
    assert_eq!(
        candidate.publication.directory,
        follow.config.initial_publication
    );
    let distribution = candidate.distribution.as_ref().unwrap();
    distribution
        .check_prepared_files(&candidate.publication.directory)
        .unwrap();
    let artifact = distribution
        .inventory()
        .artifacts
        .iter()
        .find(|a| a.kind == kind)
        .unwrap();
    let path = candidate.publication.directory.join(&artifact.path);
    let permissions = std::fs::metadata(&path).unwrap().permissions();
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[0] ^= 1;
    if replace {
        let replacement = path.with_extension("replacement");
        std::fs::write(&replacement, &bytes).unwrap();
        std::fs::set_permissions(&replacement, permissions).unwrap();
        std::fs::rename(replacement, &path).unwrap();
    } else {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        std::fs::set_permissions(&path, permissions).unwrap();
    }
    assert_eq!(std::fs::metadata(path).unwrap().len(), artifact.bytes);
    let error = ready.commit().await.unwrap_err();
    assert!(error.to_string().contains("changed"), "{error}");
    assert!(authority.0.withdrawn.load(Ordering::Acquire));
    assert!(!follow.config.publication_root.join("active.json").exists());
    follow.server.abort();
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn an_external_table_changed_after_preparation_cannot_activate() {
    external_prepared_file_change_is_refused(Kind::RecentTable, false).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn an_external_table_replaced_after_preparation_cannot_activate() {
    external_prepared_file_change_is_refused(Kind::RecentTable, true).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn an_external_runtime_changed_after_preparation_cannot_activate() {
    external_prepared_file_change_is_refused(Kind::RecentRuntime, false).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn an_external_runtime_replaced_after_preparation_cannot_activate() {
    external_prepared_file_change_is_refused(Kind::RecentRuntime, true).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_corruption_withdraws_until_a_verified_replacement_is_published() {
    use crate::history::validator::{Event, Identity};
    use std::os::unix::fs::{FileExt, PermissionsExt};
    use transparent_shared::publication::{IntegrityError, PREPARATION_FILE};
    let follow = follow_fixture_with_rows(true).await;
    let authority = follow.authority(Default::default());
    follow.ingest(&authority).await;
    follow.cycle(&authority).await;
    let old = authority.0.active.read().unwrap().clone();
    let distribution = old.distribution.as_ref().unwrap();
    let prefix = &old.filters.map().shards[0].manifest_digest;
    let artifact = distribution
        .inventory()
        .artifacts
        .iter()
        .find(|a| {
            a.path.starts_with(prefix) && matches!(a.kind, Kind::RecentTable | Kind::ArchiveTable)
        })
        .unwrap()
        .clone();
    let physical = old
        .publication
        .directory
        .join(&artifact.path)
        .canonicalize()
        .unwrap();
    std::fs::set_permissions(&physical, std::fs::Permissions::from_mode(0o644)).unwrap();
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&physical)
        .unwrap();
    let mut byte = [0];
    file.read_exact_at(&mut byte, 0).unwrap();
    file.write_all_at(&[byte[0] ^ 1], 0).unwrap();
    std::fs::set_permissions(&physical, std::fs::Permissions::from_mode(0o444)).unwrap();
    std::fs::remove_file(old.publication.directory.join(PREPARATION_FILE)).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let (restarted, restored) = follow.restart();
    assert!(
        restored,
        "first adoption trusts completed publisher preparation"
    );
    follow.advance(&restarted, 1).await;
    follow.cycle(&restarted).await;
    let current = restarted.0.active.read().unwrap().clone();
    assert_eq!(current.publication.height, 5);
    assert!(!restarted.0.withdrawn.load(Ordering::Acquire));
    let current_distribution = current.distribution.as_ref().unwrap();
    let validation = current_distribution
        .validation(
            &current.publication.directory,
            follow.config.recent_from,
            true,
        )
        .unwrap();
    let failure = validation
        .integrity(current_distribution.inventory(), None, &|| false)
        .unwrap_err();
    assert!(matches!(failure, IntegrityError::Mismatch { .. }));
    let identity = Identity {
        directory: old.publication.directory.clone(),
        map_sha256: old.publication.map_sha256.clone(),
        inventory_sha256: distribution.sha256().into(),
        height: old.publication.height,
        hash: old.publication.hash.clone(),
        epoch: 0,
    };
    validation_event(
        &follow.config.publication_root,
        &restarted,
        &identity,
        Event::Integrity(Err(failure)),
    );
    assert!(restarted.0.withdrawn.load(Ordering::Acquire));
    assert_eq!(
        integrity_failures(&follow.config.publication_root)
            .unwrap()
            .len(),
        1
    );
    assert!(matches!(
        restore_public(&follow.config, &current).unwrap(),
        Restore::Failed(_)
    ));
    // Restoring the correct stored bytes lets an ordinarily verified successor
    // recover without inheriting preparation from the withdrawn publication.
    let mut repaired = std::fs::read(&physical).unwrap();
    repaired[0] = byte[0];
    let replacement = physical.with_extension("repair");
    std::fs::write(&replacement, repaired).unwrap();
    std::fs::set_permissions(&replacement, std::fs::Permissions::from_mode(0o444)).unwrap();
    std::fs::rename(replacement, &physical).unwrap();
    follow.advance(&restarted, 1).await;
    follow.cycle(&restarted).await;
    assert_eq!(restarted.0.active.read().unwrap().publication.height, 6);
    assert!(!restarted.0.withdrawn.load(Ordering::Acquire));
    assert!(integrity_failures(&follow.config.publication_root)
        .unwrap()
        .is_empty());
    follow.server.abort();
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn an_inherited_candidate_cannot_clear_an_unrecorded_integrity_failure() {
    use crate::history::validator::{Event, Identity};
    use std::os::unix::fs::PermissionsExt;
    use transparent_shared::publication::{IntegrityError, PREPARATION_FILE};
    let follow = follow_fixture_with_rows(true).await;
    let authority = follow.authority(Default::default());
    follow.ingest(&authority).await;
    follow.cycle(&authority).await;
    let old = authority.0.active.read().unwrap().clone();
    let distribution = old.distribution.as_ref().unwrap();
    let prefix = &old.filters.map().shards[0].manifest_digest;
    let artifact = distribution
        .inventory()
        .artifacts
        .iter()
        .find(|a| {
            a.path.starts_with(prefix) && matches!(a.kind, Kind::RecentTable | Kind::ArchiveTable)
        })
        .unwrap();
    let physical = old
        .publication
        .directory
        .join(&artifact.path)
        .canonicalize()
        .unwrap();
    let correct = std::fs::read(&physical).unwrap();
    let mut corrupt = correct.clone();
    corrupt[0] ^= 1;
    std::fs::set_permissions(&physical, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::write(&physical, corrupt).unwrap();
    std::fs::set_permissions(&physical, std::fs::Permissions::from_mode(0o444)).unwrap();
    std::fs::remove_file(old.publication.directory.join(PREPARATION_FILE)).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let (restarted, restored) = follow.restart();
    assert!(restored);
    follow.advance(&restarted, 1).await;
    let Input::Work(work) =
        acquire_history(&follow.config, &follow.client, &follow.store, &restarted)
            .await
            .unwrap()
    else {
        panic!("new durable work expected");
    };
    let Input::Work(ready) = prepare_follow(&follow.config, &follow.client, &restarted, work)
        .await
        .unwrap()
    else {
        panic!("a prepared candidate expected");
    };
    assert!(ready
        .candidate()
        .candidate
        .distribution
        .as_ref()
        .unwrap()
        .requires_validation());
    let validation = distribution
        .validation(&old.publication.directory, follow.config.recent_from, true)
        .unwrap();
    let failure = validation
        .integrity(distribution.inventory(), None, &|| false)
        .unwrap_err();
    assert!(matches!(failure, IntegrityError::Mismatch { .. }));

    // Deliver the completed background hash after foreground preparation.
    // Removing its parent temporarily makes the actual durable write fail
    // without leaving an unreadable record that would independently block activation.
    let unavailable = follow._root.path().join("unavailable-publications");
    std::fs::rename(&follow.config.publication_root, &unavailable).unwrap();
    validation_event(
        &follow.config.publication_root,
        &restarted,
        &Identity {
            directory: old.publication.directory.clone(),
            map_sha256: old.publication.map_sha256.clone(),
            inventory_sha256: distribution.sha256().into(),
            height: old.publication.height,
            hash: old.publication.hash.clone(),
            epoch: 0,
        },
        Event::Integrity(Err(failure)),
    );
    std::fs::rename(unavailable, &follow.config.publication_root).unwrap();
    assert_eq!(
        restarted.0.status.read().unwrap()["integrity_validation"]["recorded"],
        false
    );
    assert!(integrity_failures(&follow.config.publication_root)
        .unwrap()
        .is_empty());
    assert!(restarted.0.integrity_failed.load(Ordering::Acquire));
    assert!(restarted.0.withdrawn.load(Ordering::Acquire));

    let error = ready.commit().await.unwrap_err();
    assert!(error
        .to_string()
        .contains("inherited preparation cannot clear an integrity failure"));
    assert!(restarted.0.integrity_failed.load(Ordering::Acquire));
    assert!(restarted.0.withdrawn.load(Ordering::Acquire));
    assert_eq!(
        restarted.0.active.read().unwrap().publication.directory,
        old.publication.directory
    );
    let saved: ActivePublication = serde_json::from_slice(
        &std::fs::read(follow.config.publication_root.join("active.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(saved.directory, old.publication.directory);

    // Ordinary verification of replacement bytes can still recover at the
    // same pending height, despite the rejected candidate's activation intent.
    let replacement = physical.with_extension("repair");
    std::fs::write(&replacement, correct).unwrap();
    std::fs::set_permissions(&replacement, std::fs::Permissions::from_mode(0o444)).unwrap();
    std::fs::rename(replacement, physical).unwrap();
    follow.cycle(&restarted).await;
    assert_eq!(restarted.0.active.read().unwrap().publication.height, 5);
    assert!(!restarted.0.integrity_failed.load(Ordering::Acquire));
    assert!(!restarted.0.withdrawn.load(Ordering::Acquire));
    assert!(!restarted
        .0
        .active
        .read()
        .unwrap()
        .distribution
        .as_ref()
        .unwrap()
        .requires_validation());
    follow.server.abort();
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread")]
async fn preparation_refuses_truncation_and_retargeted_store_links() {
    use transparent_shared::publication::{RestoreRecord, PREPARATION_FILE, RESTORE_FILE};
    let follow = follow_fixture().await;
    let authority = follow.authority(Default::default());
    follow.ingest(&authority).await;
    follow.cycle(&authority).await;
    let active = authority.0.active.read().unwrap().clone();
    let root = &active.publication.directory;
    let Restore::Restored(restored) = restore_public(&follow.config, &active).unwrap() else {
        panic!("completed")
    };
    let completion: RestoreRecord =
        serde_json::from_slice(&std::fs::read(root.join(RESTORE_FILE)).unwrap()).unwrap();
    let saved = std::fs::read(root.join(PREPARATION_FILE)).unwrap();
    let artifact = restored
        .finalized
        .inventory()
        .artifacts
        .iter()
        .find(|a| a.kind == Kind::RecentRuntime)
        .unwrap();
    let link = root.join(&artifact.path);
    let target = std::fs::read_link(&link).unwrap();
    std::fs::remove_file(&link).unwrap();
    // Even a controlled store target must be the artifact's own digest.
    let wrong = restored
        .finalized
        .inventory()
        .artifacts
        .iter()
        .find(|a| matches!(a.kind, Kind::RecentTable | Kind::ArchiveTable))
        .unwrap();
    std::os::unix::fs::symlink(
        Path::new("..").join(OBJECT_STORE).join(&wrong.sha256),
        &link,
    )
    .unwrap();
    assert!(restored
        .publisher_preparation(&completion, Some(&saved))
        .is_err());
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(follow.config.rpc_cookie.clone(), &link).unwrap();
    assert!(restored
        .publisher_preparation(&completion, Some(&saved))
        .is_err());
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(target, &link).unwrap();
    let physical = link.canonicalize().unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&physical, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&physical)
        .unwrap()
        .set_len(artifact.bytes - 1)
        .unwrap();
    assert!(
        restore_public(&follow.config, &active).is_err(),
        "invalid completion still refuses startup"
    );
    assert!(restored
        .publisher_preparation(&completion, Some(&saved))
        .is_err());
    follow.server.abort();
}
