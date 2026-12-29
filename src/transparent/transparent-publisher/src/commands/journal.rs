//! Compare and verify committed v5 packed-segment Transparent journals.

use crate::ingest::BoxError;
use clap::{Parser, Subcommand};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use transparent_shared::journal::{
    format::{implied_events, JournalMode, V5_STORE_VERSION},
    packed::PackedJournalStore,
    upgrade::{hash_canonical_block, Block, Snapshot},
};
use zakura_pir_protocol::transparent::events::check_transaction_consistency;

#[derive(Parser)]
#[command(name = "pir-publisher journal")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Compare two v5 journals or audit derived events and display records in one Details journal.
    Diff {
        old: PathBuf,
        #[arg(required_unless_present = "rederive")]
        new: Option<PathBuf>,
        #[arg(long)]
        rederive: bool,
        #[arg(long)]
        start_height: Option<u64>,
        #[arg(long)]
        stop_height: Option<u64>,
    },
    /// Check a live v5 journal against this binary without opening a writer.
    Check {
        journal: PathBuf,
        #[arg(long)]
        txid_display: bool,
        /// Verify every sealed segment BLAKE3 digest in addition to the active tail and newest footer.
        #[arg(long)]
        full: bool,
    },
}

#[derive(Default, serde::Serialize)]
struct Counts {
    blocks: u64,
    events: u64,
    records: u64,
    missing_indices: u64,
}

impl Counts {
    fn add(&mut self, block: &Block) {
        self.blocks += 1;
        self.events += block.events.len() as u64;
        self.records += block.transaction_indices.len() as u64;
        self.missing_indices += block
            .transaction_indices
            .iter()
            .filter(|i| i.is_none())
            .count() as u64;
    }
}

fn check_range(source: &Snapshot, start: u64, stop: u64) -> Result<(), BoxError> {
    if start > stop || source.block_hash_at(start).is_none() || source.block_hash_at(stop).is_none()
    {
        return Err(format!("range {start}..={stop} outside committed journal").into());
    }
    Ok(())
}

fn verify_events(block: &Block, height: u64) -> Result<(), BoxError> {
    let Some(records) = &block.records else {
        return Err("--rederive requires a Details journal".into());
    };
    let indexed: Vec<(u16, _)> = block
        .transaction_indices
        .iter()
        .zip(records)
        .map(|(i, record)| {
            record.display_record().map_err(|e| e.to_string())?;
            i.map(|tx_index| (tx_index, record))
                .ok_or_else(|| format!("missing transaction index at height {height}"))
        })
        .collect::<Result<_, _>>()?;
    let derived = implied_events(height, indexed)?;
    check_transaction_consistency(derived.iter().map(|(_, event)| event))?;
    if derived != block.events {
        return Err(format!("derived events differ at height {height}").into());
    }
    Ok(())
}

fn compare(left: &Block, right: &Block, height: u64) -> Result<(), BoxError> {
    if left.hash != right.hash {
        return Err(format!("block hash differs at height {height}").into());
    }
    if left.events != right.events {
        return Err(format!("events differ at height {height}").into());
    }
    if left.records != right.records {
        return Err(format!("display records differ at height {height}").into());
    }
    if left.transaction_indices != right.transaction_indices {
        return Err(format!("transaction indices differ at height {height}").into());
    }
    Ok(())
}

fn receipt(
    source: &Snapshot,
    target_version: u16,
    start: u64,
    stop: u64,
    counts: Counts,
    stream_sha256: String,
    content_sha256: String,
) -> Result<serde_json::Value, BoxError> {
    source.check_anchor(stop)?;
    Ok(serde_json::json!({
        "source_version": source.version(),
        "store_version": target_version,
        "genesis_hash": source.genesis_hash(),
        "details": source.details(),
        "start_height": start,
        "stop_height": stop,
        "terminal_block_hash": source.block_hash_at(stop).ok_or("missing terminal block")?.to_display_hex(),
        "counts": counts,
        "stream_sha256": stream_sha256,
        "content_sha256": content_sha256,
    }))
}

fn diff(
    old: &Path,
    new: Option<&Path>,
    rederive: bool,
    start: Option<u64>,
    stop: Option<u64>,
) -> Result<serde_json::Value, BoxError> {
    let left = Snapshot::open(old)?;
    let right = new.map(Snapshot::open).transpose()?;
    let first = start.unwrap_or(left.start_height());
    let last = stop.unwrap_or(left.covered_through().ok_or("empty journal")?);
    for s in std::iter::once(&left).chain(&right) {
        if s.genesis_hash() != left.genesis_hash() || s.details() != left.details() {
            return Err("journal network or product mismatch".into());
        }
        if start.is_none() && s.start_height() != first
            || stop.is_none() && s.covered_through() != Some(last)
        {
            return Err("journal coverage differs".into());
        }
        check_range(s, first, last)?;
    }
    let mut counts = Counts::default();
    let mut right_counts = right.as_ref().map(|_| Counts::default());
    let mut left_hasher = Sha256::new();
    let mut left_content_hasher = Sha256::new();
    let mut right_hasher = right.as_ref().map(|_| Sha256::new());
    let mut right_content_hasher = right.as_ref().map(|_| Sha256::new());
    for h in first..=last {
        let block = left.block(h).map_err(|e| format!("left block {h}: {e}"))?;
        hash_canonical_block(&mut left_hasher, h, &block, true)?;
        hash_canonical_block(&mut left_content_hasher, h, &block, false)?;
        if let Some(other) = &right {
            let other_block = other
                .block(h)
                .map_err(|e| format!("right block {h}: {e}"))?;
            compare(&block, &other_block, h)?;
            hash_canonical_block(right_hasher.as_mut().unwrap(), h, &other_block, true)?;
            hash_canonical_block(
                right_content_hasher.as_mut().unwrap(),
                h,
                &other_block,
                false,
            )?;
            right_counts.as_mut().unwrap().add(&other_block);
        }
        if rederive {
            verify_events(&block, h)?;
        }
        counts.add(&block);
    }
    if let Some(other) = &right {
        other.check_anchor(last)?;
        other.verify_sealed_segments()?;
        other.verify_active_tail()?;
    }
    left.verify_sealed_segments()?;
    left.verify_active_tail()?;
    let left_digest = hex::encode(left_hasher.finalize());
    let left_content_digest = hex::encode(left_content_hasher.finalize());
    let right_digest = right_hasher.map(|h| hex::encode(h.finalize()));
    let right_content_digest = right_content_hasher.map(|h| hex::encode(h.finalize()));
    if let Some(ref rs) = right_digest {
        if rs != &left_digest {
            return Err("canonical stream digest mismatch between journals".into());
        }
    }
    let target_version = right.as_ref().map_or(left.version(), Snapshot::version);
    let mut report = receipt(
        &left,
        target_version,
        first,
        last,
        counts,
        left_digest,
        left_content_digest,
    )?;
    if let Some(rs) = right_digest {
        report["right_stream_sha256"] = rs.into();
    }
    if let Some(rc) = right_content_digest {
        report["right_content_sha256"] = rc.into();
    }
    if let Some(rcounts) = right_counts {
        report["right_counts"] = serde_json::to_value(rcounts)?;
    }
    Ok(report)
}

/// Check a v5 packed journal read-only with optional full sealed-segment hashing.
pub fn check_v5(journal: &Path, details: bool, full: bool) -> Result<serde_json::Value, BoxError> {
    let store = PackedJournalStore::open_existing(journal)?;
    if store.version() != V5_STORE_VERSION {
        return Err(format!(
            "{}: unsupported journal version {}; v5 packed journal required",
            journal.display(),
            store.version()
        )
        .into());
    }
    let expected_mode = if details {
        JournalMode::FullDetails
    } else {
        JournalMode::EventsOnly
    };
    if store.mode() != expected_mode {
        return Err(format!(
            "{}: journal mode {:?} disagrees with expected {:?}",
            journal.display(),
            store.mode(),
            expected_mode
        )
        .into());
    }
    let height = store.covered_through();
    let (verified_tail_blocks, verified_sealed_segments) = if full {
        let sealed = store.verify_sealed_segments()?.len();
        let tail = store.verify_active_tail()?;
        (tail, sealed)
    } else {
        let (tail, last_sealed) = store.verify_quick()?;
        (tail, usize::from(last_sealed.is_some()))
    };
    Ok(serde_json::json!({
        "store_version": store.version(),
        "mode": store.mode(),
        "covered_through": height,
        "sealed_segments": store.sealed_segment_count(),
        "verified_sealed_segments": verified_sealed_segments,
        "verified_tail_blocks": verified_tail_blocks,
    }))
}

/// Check the configured live v5 journal before a deploy switches the publisher.
pub fn check(journal: &Path, details: bool) -> Result<serde_json::Value, BoxError> {
    check_v5(journal, details, false)
}

pub async fn run(args: Vec<std::ffi::OsString>) -> Result<(), BoxError> {
    let started = std::time::Instant::now();
    let mut report = match Cli::parse_from(args).command {
        Command::Diff {
            old,
            new,
            rederive,
            start_height,
            stop_height,
        } => diff(&old, new.as_deref(), rederive, start_height, stop_height)?,
        Command::Check {
            journal,
            txid_display,
            full,
        } => check_v5(&journal, txid_display, full)?,
    };
    report["elapsed_seconds"] = started.elapsed().as_secs_f64().into();
    println!("{report}");
    Ok(())
}

#[cfg(all(test, feature = "fixtures"))]
mod tests;
