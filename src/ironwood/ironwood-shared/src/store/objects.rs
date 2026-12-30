//! Domain-neutral persistence wrapper over `pir_publication::PublishedObjectStore`
//! and durable JSON record replacement (`pir_publication::records::persist`).

use std::io::Read;
use std::path::{Path, PathBuf};

use pir_publication::{ObjectReference, PublishedObjectStore};
use serde::{de::DeserializeOwned, Serialize};

use super::error::StoreError;

const STATE_RECORD_FILE: &str = "state.json";
const OBJECTS_SUBDIR: &str = "objects";

/// Low-level content-addressed object and durable manifest persistence handle.
///
/// Isolates filesystem layout (`objects/` + `state.json`), read-only object installation,
/// verified streaming reads, and crash-safe two-phase retention commits from higher-level
/// PKI Registry and Payment Discovery publication logic.
pub(super) struct ObjectStoreHandle {
    root: PathBuf,
    state_path: PathBuf,
    objects: PublishedObjectStore,
}

impl ObjectStoreHandle {
    /// Opens or creates the store root and its content-addressed `objects/` directory.
    pub(super) fn open(root: PathBuf) -> Result<Self, StoreError> {
        std::fs::create_dir_all(&root)?;
        let objects = PublishedObjectStore::open(root.join(OBJECTS_SUBDIR))?;
        let state_path = root.join(STATE_RECORD_FILE);
        Ok(Self {
            root,
            state_path,
            objects,
        })
    }

    #[inline]
    pub(super) fn root(&self) -> &Path {
        &self.root
    }

    /// Reads and deserializes `state.json`, returning `T::default()` if not yet created.
    pub(super) fn load_record<T: DeserializeOwned + Default>(
        &self,
    ) -> Result<(T, bool), StoreError> {
        match std::fs::read(&self.state_path) {
            Ok(bytes) => Ok((serde_json::from_slice(&bytes)?, true)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok((T::default(), false)),
            Err(err) => Err(StoreError::Io(err)),
        }
    }

    /// Reads and deserializes `state.json`, failing closed if the file is missing.
    pub(super) fn load_record_strict<T: DeserializeOwned>(&self) -> Result<T, StoreError> {
        let bytes = std::fs::read(&self.state_path).map_err(StoreError::Io)?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// Atomically replaces `state.json` without modifying retained object sets.
    pub(super) fn persist_record<T: Serialize>(&self, record: &T) -> Result<(), StoreError> {
        pir_publication::records::persist(&self.state_path, record)
            .map_err(StoreError::RecordPersist)
    }

    /// Installs immutable bytes under their SHA-256 digest without yet authorizing serving.
    pub(super) fn install_bytes(&self, bytes: &[u8]) -> Result<ObjectReference, StoreError> {
        Ok(self.objects.store(bytes)?)
    }

    /// Reads a retained object and verifies its exact byte length against `reference.bytes`.
    pub(super) fn read_retained(&self, reference: &ObjectReference) -> Result<Vec<u8>, StoreError> {
        read_from_objects(&self.objects, reference)
    }

    pub(super) fn has_retained(&self, reference: &ObjectReference) -> bool {
        self.objects
            .open_retained(&reference.sha256)
            .and_then(|f| f.metadata())
            .is_ok_and(|m| m.is_file() && m.len() == reference.bytes)
    }

    pub(super) fn has_installed(&self, reference: &ObjectReference) -> bool {
        pir_publication::is_object_digest(&reference.sha256)
            && pir_publication::open_object_file(
                &self.root.join(OBJECTS_SUBDIR).join(&reference.sha256),
                Some(reference.bytes),
            )
            .is_ok()
    }

    pub(super) fn read_installed(
        &self,
        reference: &ObjectReference,
    ) -> Result<Vec<u8>, StoreError> {
        let mut file = pir_publication::open_object_file(
            &self.root.join(OBJECTS_SUBDIR).join(&reference.sha256),
            Some(reference.bytes),
        )
        .map_err(|_| StoreError::ObjectNotFound {
            sha256: reference.sha256.clone(),
        })?;
        let mut bytes = Vec::with_capacity(reference.bytes as usize);
        file.read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    pub(super) fn read_state_from_root(root: &Path) -> Result<Option<Vec<u8>>, StoreError> {
        match std::fs::read(root.join(STATE_RECORD_FILE)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(StoreError::Io(err)),
        }
    }

    pub(super) fn read_retained_by_sha256_from_root(
        root: &Path,
        sha256: &str,
    ) -> Result<Vec<u8>, StoreError> {
        let objects = PublishedObjectStore::open(root.join(OBJECTS_SUBDIR))?;
        let mut file = objects
            .open_retained(sha256)
            .map_err(|_| StoreError::ObjectNotFound {
                sha256: sha256.to_owned(),
            })?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    /// Reads a retained object directly from `root` without holding a lock on
    /// [`crate::store::IronwoodPublicationStore`].
    pub(super) fn read_retained_from_root(
        root: &Path,
        reference: &ObjectReference,
    ) -> Result<Vec<u8>, StoreError> {
        let objects = PublishedObjectStore::open(root.join(OBJECTS_SUBDIR))?;
        read_from_objects(&objects, reference)
    }

    /// Crash-safe two-phase commit advancing `state.json` and garbage-collecting evicted objects:
    /// 1. Retains the union of `previous_refs` and `next_refs` so a crash before rename leaves
    ///    the old manifest intact and readable.
    /// 2. Atomically replaces `state.json` via `pir_publication::records::persist`.
    /// 3. Narrows retention to `next_refs`, removing evicted objects no longer referenced.
    pub(super) fn commit_record_with_retention<T: Serialize>(
        &self,
        record: &T,
        previous_refs: Vec<ObjectReference>,
        next_refs: Vec<ObjectReference>,
    ) -> Result<(), StoreError> {
        let mut union_refs = previous_refs;
        union_refs.extend(next_refs.iter().cloned());
        self.objects.retain_publication(union_refs, 0, 1)?;
        self.persist_record(record)?;
        self.objects.retain_publication(next_refs, 0, 1)?;
        Ok(())
    }
}

fn read_from_objects(
    objects: &PublishedObjectStore,
    reference: &ObjectReference,
) -> Result<Vec<u8>, StoreError> {
    let mut file =
        objects
            .open_retained(&reference.sha256)
            .map_err(|_| StoreError::ObjectNotFound {
                sha256: reference.sha256.clone(),
            })?;
    let mut bytes = Vec::with_capacity(reference.bytes as usize);
    file.read_to_end(&mut bytes)?;
    if bytes.len() as u64 != reference.bytes {
        return Err(StoreError::Integrity {
            reason: format!(
                "object {} byte length mismatch: expected {}, got {}",
                reference.sha256,
                reference.bytes,
                bytes.len()
            ),
        });
    }
    Ok(bytes)
}
