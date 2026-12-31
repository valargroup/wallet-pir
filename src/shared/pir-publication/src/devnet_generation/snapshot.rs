//! Pre-reset snapshot verification and crash-safe atomic restore/wipe operations.

use super::invalid_data;
use pir_control::durable::IO_BUFFER_BYTES;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};

pub const SNAPSHOT_MANIFEST_SCHEMA: &str = "wallet-pir-devnet-snapshot/1";
pub const SNAPSHOT_MANIFEST_FILE: &str = "snapshot.json";
const STAGING_PREFIX: &str = ".devnet-staging-";
const OBSOLETE_PREFIX: &str = ".devnet-obsolete-";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotFile {
    pub relative_path: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotManifest {
    pub schema: String,
    pub product: String,
    pub height: u64,
    pub block_hash: String,
    pub files: Vec<SnapshotFile>,
}

/// Restores the highest valid snapshot for `product` at `height <= reset_height`
/// whose `(height, block_hash)` is confirmed canonical by `check_anchor`, verifying
/// every file's regular-file status, byte length, and SHA-256 during atomic staging.
/// Returns `Some("<name>@<height>")` when restored, or `None` when none qualifies.
pub fn restore_best_snapshot<F>(
    snapshot_root: &Path,
    product: &str,
    reset_height: u64,
    target_dir: &Path,
    attempt_id: &str,
    mut check_anchor: F,
) -> io::Result<Option<String>>
where
    F: FnMut(u64, &str) -> Result<bool, String>,
{
    let entries = match fs::read_dir(snapshot_root.join(product)) {
        Ok(e) => e,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut candidates = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if is_work_dir(&name) {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            continue;
        }
        let Some(manifest) = fs::read(path.join(SNAPSHOT_MANIFEST_FILE))
            .ok()
            .and_then(|b| serde_json::from_slice::<SnapshotManifest>(&b).ok())
            .filter(|m| {
                m.schema == SNAPSHOT_MANIFEST_SCHEMA
                    && m.product == product
                    && m.height <= reset_height
                    && m.block_hash.len() == 64
                    && m.block_hash.bytes().all(|b| b.is_ascii_hexdigit())
            })
        else {
            continue;
        };
        candidates.push((manifest.height, name, path, manifest));
    }
    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

    for (_, name, path, manifest) in candidates {
        match check_anchor(manifest.height, &manifest.block_hash) {
            Ok(true) => {}
            Ok(false) => continue,
            Err(e) => {
                return Err(invalid_data(format!(
                    "chain anchor check failed for '{name}' at height {}: {e}",
                    manifest.height
                )));
            }
        }
        if stage_and_swap(&path, &manifest, target_dir, attempt_id).is_ok() {
            return Ok(Some(format!("{name}@{}", manifest.height)));
        }
    }
    Ok(None)
}

fn stage_and_swap(
    snapshot_dir: &Path,
    manifest: &SnapshotManifest,
    target_dir: &Path,
    attempt_id: &str,
) -> io::Result<()> {
    let staging = prepare_staging_dir(target_dir, attempt_id)?;
    let staged = (|| -> io::Result<()> {
        for entry in &manifest.files {
            let rel = safe_relative_path(&entry.relative_path)?;
            let src = snapshot_dir.join(&rel);
            let meta = fs::symlink_metadata(&src)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(invalid_data("snapshot entry is not a regular file"));
            }
            let dst = staging.join(&rel);
            if let Some(parent) = dst.parent() {
                fs::create_dir_all(parent)?;
            }
            let (bytes, sha256) = copy_and_hash_synced(&src, &dst)?;
            if bytes != entry.bytes || sha256 != entry.sha256 {
                return Err(invalid_data("snapshot file digest or length mismatch"));
            }
        }
        sync_dir(&staging)
    })();
    if let Err(err) = staged {
        let _ = fs::remove_dir_all(&staging);
        return Err(err);
    }
    swap_directory_atomic(&staging, target_dir, attempt_id)
}

/// Atomically replaces `target_dir` with a clean empty directory.
pub fn wipe_directory_atomic(target_dir: &Path, attempt_id: &str) -> io::Result<()> {
    let staging = prepare_staging_dir(target_dir, attempt_id)?;
    sync_dir(&staging)?;
    swap_directory_atomic(&staging, target_dir, attempt_id)
}

/// Removes leftover `.devnet-staging-*` and `.devnet-obsolete-*` entries in `parent_dir`.
pub fn cleanup_stale_work_dirs(parent_dir: &Path) -> io::Result<()> {
    let entries = match fs::read_dir(parent_dir) {
        Ok(e) => e,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        if is_work_dir(&entry.file_name().to_string_lossy()) {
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

fn is_work_dir(name: &str) -> bool {
    name.starts_with(STAGING_PREFIX) || name.starts_with(OBSOLETE_PREFIX)
}

fn parent_dir(target: &Path) -> io::Result<&Path> {
    target
        .parent()
        .ok_or_else(|| invalid_data(format!("'{}' has no parent", target.display())))
}

fn prepare_staging_dir(target_dir: &Path, attempt_id: &str) -> io::Result<PathBuf> {
    let parent = parent_dir(target_dir)?;
    fs::create_dir_all(parent)?;
    let staging = parent.join(format!("{STAGING_PREFIX}{attempt_id}"));
    if staging.exists() {
        fs::remove_dir_all(&staging)?;
    }
    fs::create_dir_all(&staging)?;
    Ok(staging)
}

fn swap_directory_atomic(staging: &Path, target: &Path, attempt_id: &str) -> io::Result<()> {
    let parent = parent_dir(target)?;
    let obsolete = parent.join(format!("{OBSOLETE_PREFIX}{attempt_id}"));
    if obsolete.exists() {
        fs::remove_dir_all(&obsolete)?;
    }
    let had_target = target.exists();
    if had_target {
        fs::rename(target, &obsolete)?;
    }
    if let Err(err) = fs::rename(staging, target) {
        if had_target {
            let _ = fs::rename(&obsolete, target);
        }
        let _ = fs::remove_dir_all(staging);
        return Err(err);
    }
    sync_dir(parent)?;
    if had_target {
        let _ = fs::remove_dir_all(&obsolete);
    }
    Ok(())
}

fn copy_and_hash_synced(src: &Path, dst: &Path) -> io::Result<(u64, String)> {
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
        total = total
            .checked_add(n as u64)
            .ok_or_else(|| invalid_data("snapshot file length overflow"))?;
    }
    writer.sync_all()?;
    Ok((total, hex::encode(hasher.finalize())))
}

fn safe_relative_path(raw: &str) -> io::Result<PathBuf> {
    if raw.is_empty() || raw.contains('\\') {
        return Err(invalid_data(format!("invalid relative path '{raw}'")));
    }
    let mut out = PathBuf::new();
    for c in Path::new(raw).components() {
        match c {
            Component::Normal(p) => out.push(p),
            _ => return Err(invalid_data(format!("disallowed path '{raw}'"))),
        }
    }
    if out.as_os_str().is_empty() {
        return Err(invalid_data("empty relative path"));
    }
    Ok(out)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Test helper that writes a valid `SnapshotManifest` tree from `source_dir`.
#[cfg(any(test, feature = "test-support"))]
pub fn capture_test_snapshot(
    product: &str,
    snapshot_name: &str,
    height: u64,
    block_hash: &str,
    source_dir: &Path,
    snapshot_root: &Path,
) -> io::Result<()> {
    let dst_dir = snapshot_root.join(product).join(snapshot_name);
    fs::create_dir_all(&dst_dir)?;
    let mut files = Vec::new();
    fn walk(root: &Path, cur: &Path, dst: &Path, out: &mut Vec<SnapshotFile>) -> io::Result<()> {
        for entry in fs::read_dir(cur)? {
            let path = entry?.path();
            let rel = path.strip_prefix(root).unwrap();
            let name = path.file_name().unwrap().to_string_lossy();
            if path.is_dir() {
                walk(root, &path, dst, out)?;
            } else if path.is_file() && !name.ends_with(".lock") && !name.ends_with(".tmp") {
                let target = dst.join(rel);
                if let Some(p) = target.parent() {
                    fs::create_dir_all(p)?;
                }
                let (bytes, sha256) = copy_and_hash_synced(&path, &target)?;
                out.push(SnapshotFile {
                    relative_path: rel.to_string_lossy().replace('\\', "/"),
                    bytes,
                    sha256,
                });
            }
        }
        Ok(())
    }
    walk(source_dir, source_dir, &dst_dir, &mut files)?;
    let manifest = SnapshotManifest {
        schema: SNAPSHOT_MANIFEST_SCHEMA.into(),
        product: product.into(),
        height,
        block_hash: block_hash.to_ascii_lowercase(),
        files,
    };
    fs::write(
        dst_dir.join(SNAPSHOT_MANIFEST_FILE),
        serde_json::to_vec_pretty(&manifest).map_err(invalid_data)?,
    )
}
