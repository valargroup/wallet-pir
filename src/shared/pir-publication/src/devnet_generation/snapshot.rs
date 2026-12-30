//! Pre-reset snapshot capture, SHA-256 verification, boundary selection, and
//! crash-safe atomic restore/wipe operations.

use super::{random_attempt_id, DevnetGenerationError};
use pir_control::durable::{replace_durable, IO_BUFFER_BYTES};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};

/// Schema identifier for a verified pre-reset snapshot manifest.
pub const SNAPSHOT_MANIFEST_SCHEMA: &str = "wallet-pir-devnet-snapshot/1";

/// Manifest filename stored at the root of each snapshot directory.
pub const SNAPSHOT_MANIFEST_FILE: &str = "snapshot.json";

/// Prefix for staging directories created beside a target directory during restore.
const STAGING_PREFIX: &str = ".devnet-staging-";

/// Prefix for obsolete directories renamed aside before recursive deletion.
const OBSOLETE_PREFIX: &str = ".devnet-obsolete-";

/// One regular file covered by a [`SnapshotManifest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotFile {
    pub relative_path: String,
    pub bytes: u64,
    pub sha256: String,
}

/// Self-verifying manifest for a product state snapshot taken at a chain boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotManifest {
    pub schema: String,
    pub product: String,
    pub height: u64,
    /// 64-hex RPC display-order block hash at `height`.
    pub block_hash: String,
    pub files: Vec<SnapshotFile>,
}

/// A verified snapshot candidate ready for atomic restore.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotCandidate {
    pub name: String,
    pub directory: PathBuf,
    pub manifest: SnapshotManifest,
}

/// Captures regular files from `source_dir` into `<snapshot_root>/<product>/<snapshot_name>`
/// with an atomic SHA-256 [`SnapshotManifest`].
///
/// Lock files (`*.lock`) and temporary files (`*.tmp`) are excluded so live
/// process lock handles are never baked into portable snapshots.
pub fn capture_snapshot(
    product: &str,
    snapshot_name: &str,
    height: u64,
    block_hash: &str,
    source_dir: &Path,
    snapshot_root: &Path,
) -> Result<SnapshotCandidate, DevnetGenerationError> {
    validate_segment(product, "product")?;
    validate_segment(snapshot_name, "snapshot_name")?;
    validate_block_hash(block_hash)?;
    if !source_dir.is_dir() {
        return Err(DevnetGenerationError::InvalidSnapshot(format!(
            "source directory '{}' does not exist",
            source_dir.display()
        )));
    }

    let product_root = snapshot_root.join(product);
    fs::create_dir_all(&product_root)?;
    let target_dir = product_root.join(snapshot_name);
    let attempt = random_attempt_id();
    let staging_dir = product_root.join(format!("{STAGING_PREFIX}{attempt}"));
    fs::create_dir_all(&staging_dir)?;

    let capture_result = (|| -> Result<SnapshotManifest, DevnetGenerationError> {
        let mut files = Vec::new();
        collect_and_copy(source_dir, source_dir, &staging_dir, &mut files)?;
        files.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
        let manifest = SnapshotManifest {
            schema: SNAPSHOT_MANIFEST_SCHEMA.into(),
            product: product.to_owned(),
            height,
            block_hash: block_hash.to_ascii_lowercase(),
            files,
        };
        let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
        replace_durable(&staging_dir.join(SNAPSHOT_MANIFEST_FILE), |f| {
            f.write_all(&manifest_bytes)?;
            f.write_all(b"\n")
        })?;
        sync_dir(&staging_dir)?;
        Ok(manifest)
    })();

    let manifest = match capture_result {
        Ok(manifest) => manifest,
        Err(err) => {
            let _ = fs::remove_dir_all(&staging_dir);
            return Err(err);
        }
    };

    swap_directory_atomic(&staging_dir, &target_dir, &attempt)?;
    Ok(SnapshotCandidate {
        name: snapshot_name.to_owned(),
        directory: target_dir,
        manifest,
    })
}

/// Validates a snapshot directory against `expected_product` and `reset_height`,
/// verifying every listed file's exact byte length and SHA-256 digest.
pub fn verify_snapshot(
    snapshot_dir: &Path,
    expected_product: &str,
    reset_height: u64,
) -> Result<SnapshotManifest, DevnetGenerationError> {
    let meta = fs::symlink_metadata(snapshot_dir)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(DevnetGenerationError::InvalidSnapshot(format!(
            "snapshot '{}' must be a regular directory",
            snapshot_dir.display()
        )));
    }
    let manifest_bytes = fs::read(snapshot_dir.join(SNAPSHOT_MANIFEST_FILE))?;
    let manifest: SnapshotManifest = serde_json::from_slice(&manifest_bytes)?;
    if manifest.schema != SNAPSHOT_MANIFEST_SCHEMA {
        return Err(DevnetGenerationError::InvalidSnapshot(format!(
            "unsupported snapshot schema '{}'",
            manifest.schema
        )));
    }
    if manifest.product != expected_product {
        return Err(DevnetGenerationError::InvalidSnapshot(format!(
            "snapshot product '{}' does not match expected '{expected_product}'",
            manifest.product
        )));
    }
    if manifest.height > reset_height {
        return Err(DevnetGenerationError::InvalidSnapshot(format!(
            "snapshot height {} exceeds reset_height {reset_height}",
            manifest.height
        )));
    }
    validate_block_hash(&manifest.block_hash)?;

    for entry in &manifest.files {
        let rel = safe_relative_path(&entry.relative_path)?;
        let full = snapshot_dir.join(&rel);
        let file_meta = fs::symlink_metadata(&full)?;
        if file_meta.file_type().is_symlink() || !file_meta.is_file() {
            return Err(DevnetGenerationError::InvalidSnapshot(format!(
                "snapshot entry '{}' is not a regular file",
                entry.relative_path
            )));
        }
        let (bytes, sha256) = hash_file(&full)?;
        if bytes != entry.bytes || sha256 != entry.sha256 {
            return Err(DevnetGenerationError::InvalidSnapshot(format!(
                "snapshot entry '{}' digest or length mismatch (expected {} bytes {}, got {} bytes {})",
                entry.relative_path, entry.bytes, entry.sha256, bytes, sha256
            )));
        }
    }
    Ok(manifest)
}

/// Selects the highest valid snapshot for `product` at `height <= reset_height`
/// whose `(height, block_hash)` is confirmed canonical by `check_anchor` and
/// whose manifest files pass SHA-256 verification.
pub fn select_snapshot<F>(
    snapshot_root: &Path,
    product: &str,
    reset_height: u64,
    mut check_anchor: F,
) -> Result<Option<SnapshotCandidate>, DevnetGenerationError>
where
    F: FnMut(u64, &str) -> Result<bool, String>,
{
    let product_root = snapshot_root.join(product);
    let entries = match fs::read_dir(&product_root) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };

    let mut candidates = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with(STAGING_PREFIX) || name.starts_with(OBSOLETE_PREFIX) {
            continue;
        }
        let path = entry.path();
        let Ok(manifest_bytes) = fs::read(path.join(SNAPSHOT_MANIFEST_FILE)) else {
            continue;
        };
        let Ok(manifest) = serde_json::from_slice::<SnapshotManifest>(&manifest_bytes) else {
            continue;
        };
        if manifest.schema != SNAPSHOT_MANIFEST_SCHEMA
            || manifest.product != product
            || manifest.height > reset_height
        {
            continue;
        }
        candidates.push((manifest.height, name, path));
    }

    // Prefer the highest boundary snapshot at or below reset_height.
    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

    for (_, name, path) in candidates {
        let Ok(manifest) = verify_snapshot(&path, product, reset_height) else {
            continue;
        };
        match check_anchor(manifest.height, &manifest.block_hash) {
            Ok(true) => {
                return Ok(Some(SnapshotCandidate {
                    name,
                    directory: path,
                    manifest,
                }));
            }
            Ok(false) => continue,
            Err(err) => {
                return Err(DevnetGenerationError::InvalidState(format!(
                    "chain anchor verification failed for snapshot '{name}' at height {}: {err}",
                    manifest.height
                )));
            }
        }
    }
    Ok(None)
}

/// Atomically restores a verified [`SnapshotCandidate`] into `target_dir`.
///
/// Copies every verified file into a sibling staging directory, syncs files and
/// directories, moves any existing `target_dir` aside, renames staging into
/// place, syncs the parent directory, and deletes the obsolete copy.
pub fn restore_snapshot_atomic(
    candidate: &SnapshotCandidate,
    target_dir: &Path,
    attempt_id: &str,
) -> Result<(), DevnetGenerationError> {
    let parent = target_dir.parent().ok_or_else(|| {
        DevnetGenerationError::InvalidState(format!(
            "target path '{}' has no parent directory",
            target_dir.display()
        ))
    })?;
    fs::create_dir_all(parent)?;
    let staging_dir = parent.join(format!("{STAGING_PREFIX}{attempt_id}"));
    if staging_dir.exists() {
        fs::remove_dir_all(&staging_dir)?;
    }
    fs::create_dir_all(&staging_dir)?;

    let stage_result = (|| -> Result<(), DevnetGenerationError> {
        for entry in &candidate.manifest.files {
            let rel = safe_relative_path(&entry.relative_path)?;
            let src = candidate.directory.join(&rel);
            let dst = staging_dir.join(&rel);
            if let Some(dst_parent) = dst.parent() {
                fs::create_dir_all(dst_parent)?;
            }
            let (bytes, sha256) = copy_and_hash_synced(&src, &dst)?;
            if bytes != entry.bytes || sha256 != entry.sha256 {
                return Err(DevnetGenerationError::InvalidSnapshot(format!(
                    "snapshot entry '{}' changed during restore",
                    entry.relative_path
                )));
            }
        }
        sync_dir(&staging_dir)?;
        Ok(())
    })();

    if let Err(err) = stage_result {
        let _ = fs::remove_dir_all(&staging_dir);
        return Err(err);
    }

    swap_directory_atomic(&staging_dir, target_dir, attempt_id)
}

/// Atomically replaces `target_dir` with a clean empty directory.
///
/// Renaming the old directory aside first prevents a crash mid-deletion from
/// leaving partially deleted files at `target_dir`.
pub fn wipe_directory_atomic(
    target_dir: &Path,
    attempt_id: &str,
) -> Result<(), DevnetGenerationError> {
    let parent = target_dir.parent().ok_or_else(|| {
        DevnetGenerationError::InvalidState(format!(
            "target path '{}' has no parent directory",
            target_dir.display()
        ))
    })?;
    fs::create_dir_all(parent)?;
    let empty_staging = parent.join(format!("{STAGING_PREFIX}{attempt_id}"));
    if empty_staging.exists() {
        fs::remove_dir_all(&empty_staging)?;
    }
    fs::create_dir_all(&empty_staging)?;
    sync_dir(&empty_staging)?;
    swap_directory_atomic(&empty_staging, target_dir, attempt_id)
}

/// Removes leftover `.devnet-staging-*` and `.devnet-obsolete-*` directories in
/// `parent_dir` after a crash mid-reset.
pub fn cleanup_stale_work_dirs(parent_dir: &Path) -> Result<(), DevnetGenerationError> {
    let entries = match fs::read_dir(parent_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with(STAGING_PREFIX) || name.starts_with(OBSOLETE_PREFIX) {
            let path = entry.path();
            if path.is_dir() {
                fs::remove_dir_all(&path)?;
            } else {
                fs::remove_file(&path)?;
            }
        }
    }
    Ok(())
}

fn swap_directory_atomic(
    staging_dir: &Path,
    target_dir: &Path,
    attempt_id: &str,
) -> Result<(), DevnetGenerationError> {
    let parent = target_dir.parent().ok_or_else(|| {
        DevnetGenerationError::InvalidState(format!(
            "target path '{}' has no parent directory",
            target_dir.display()
        ))
    })?;
    let obsolete_dir = parent.join(format!("{OBSOLETE_PREFIX}{attempt_id}"));
    if obsolete_dir.exists() {
        fs::remove_dir_all(&obsolete_dir)?;
    }
    let had_target = target_dir.exists();
    if had_target {
        fs::rename(target_dir, &obsolete_dir)?;
    }
    if let Err(err) = fs::rename(staging_dir, target_dir) {
        if had_target {
            let _ = fs::rename(&obsolete_dir, target_dir);
        }
        let _ = fs::remove_dir_all(staging_dir);
        return Err(err.into());
    }
    sync_dir(parent)?;
    if had_target {
        let _ = fs::remove_dir_all(&obsolete_dir);
    }
    Ok(())
}

fn collect_and_copy(
    root: &Path,
    current: &Path,
    staging_root: &Path,
    files: &mut Vec<SnapshotFile>,
) -> Result<(), DevnetGenerationError> {
    for entry in fs::read_dir(current)? {
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            return Err(DevnetGenerationError::InvalidSnapshot(format!(
                "refusing to snapshot symlink '{}'",
                path.display()
            )));
        }
        let file_name = entry.file_name().to_string_lossy().into_owned();
        if meta.is_dir() {
            if file_name.starts_with(STAGING_PREFIX) || file_name.starts_with(OBSOLETE_PREFIX) {
                continue;
            }
            let rel = path.strip_prefix(root).map_err(|e| {
                DevnetGenerationError::InvalidSnapshot(format!("relative path failed: {e}"))
            })?;
            fs::create_dir_all(staging_root.join(rel))?;
            collect_and_copy(root, &path, staging_root, files)?;
        } else if meta.is_file() {
            if file_name.ends_with(".lock") || file_name.ends_with(".tmp") {
                continue;
            }
            let rel = path.strip_prefix(root).map_err(|e| {
                DevnetGenerationError::InvalidSnapshot(format!("relative path failed: {e}"))
            })?;
            let rel_str = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            let dst = staging_root.join(rel);
            if let Some(parent) = dst.parent() {
                fs::create_dir_all(parent)?;
            }
            let (bytes, sha256) = copy_and_hash_synced(&path, &dst)?;
            files.push(SnapshotFile {
                relative_path: rel_str,
                bytes,
                sha256,
            });
        }
    }
    Ok(())
}

fn copy_and_hash_synced(src: &Path, dst: &Path) -> Result<(u64, String), DevnetGenerationError> {
    let mut reader = File::open(src)?;
    let mut writer = File::create(dst)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; IO_BUFFER_BYTES];
    let mut total = 0u64;
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        writer.write_all(&buf[..n])?;
        hasher.update(&buf[..n]);
        total = total.checked_add(n as u64).ok_or_else(|| {
            DevnetGenerationError::InvalidSnapshot("snapshot file byte length overflow".into())
        })?;
    }
    writer.sync_all()?;
    Ok((total, hex::encode(hasher.finalize())))
}

fn hash_file(path: &Path) -> Result<(u64, String), DevnetGenerationError> {
    let mut reader = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; IO_BUFFER_BYTES];
    let mut total = 0u64;
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total = total.checked_add(n as u64).ok_or_else(|| {
            DevnetGenerationError::InvalidSnapshot("snapshot file byte length overflow".into())
        })?;
    }
    Ok((total, hex::encode(hasher.finalize())))
}

fn safe_relative_path(raw: &str) -> Result<PathBuf, DevnetGenerationError> {
    if raw.is_empty() || raw.contains('\\') {
        return Err(DevnetGenerationError::InvalidSnapshot(format!(
            "invalid relative path '{raw}'"
        )));
    }
    let path = Path::new(raw);
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => normalized.push(part),
            _ => {
                return Err(DevnetGenerationError::InvalidSnapshot(format!(
                    "disallowed path component in '{raw}'"
                )));
            }
        }
    }
    if normalized.as_os_str().is_empty() {
        return Err(DevnetGenerationError::InvalidSnapshot(
            "empty relative path".into(),
        ));
    }
    Ok(normalized)
}

fn validate_segment(value: &str, field: &str) -> Result<(), DevnetGenerationError> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(DevnetGenerationError::InvalidSnapshot(format!(
            "invalid {field} '{value}'"
        )));
    }
    Ok(())
}

fn validate_block_hash(hash: &str) -> Result<(), DevnetGenerationError> {
    if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(DevnetGenerationError::InvalidSnapshot(format!(
            "invalid 64-hex block hash '{hash}'"
        )));
    }
    Ok(())
}

fn sync_dir(dir: &Path) -> Result<(), DevnetGenerationError> {
    File::open(dir)?.sync_all()?;
    Ok(())
}
