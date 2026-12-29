//! Convert, compare, and verify committed Transparent journal prefixes across
//! v3, v4, and v5 (packed range segments).

use crate::ingest::{zakura, BoxError};
use clap::{Parser, Subcommand, ValueEnum};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
use transparent_shared::journal::{
    display_journal::{implied_events, V2X_DIR},
    events::{EventStore, STORE_VERSION},
    format::{IndexedDisplayRecord, JournalMode, V5_STORE_VERSION},
    packed::PackedJournalStore,
    upgrade::{
        hash_canonical_block, Activation, Block, JournalUpgrade, Snapshot, UpgradePath, UPGRADE,
        V5_UPGRADE,
    },
};
use zakura_server_chain::{hash, Network};

#[derive(Parser)]
#[command(name = "pir-publisher journal")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Convert the committed prefix into a separate journal. Rerun to resume.
    Upgrade {
        #[arg(long)]
        from: PathBuf,
        #[arg(long)]
        to: PathBuf,
        #[arg(long)]
        network: Chain,
        /// Inclusive. Defaults to the last committed block before activation (v3→v4) or the tip (v4→v5).
        #[arg(long)]
        stop_height: Option<u64>,
        /// Require Details records even if the source copy lost the sidecar directory.
        #[arg(long)]
        txid_display: bool,
        /// Resolve missing transaction positions from the node only for affected blocks.
        #[arg(long)]
        zakura_cookie: Option<PathBuf>,
        #[arg(long, default_value = "http://127.0.0.1:8232")]
        zakura_rpc_url: String,
    },
    /// Compare two journals (v3/v4/v5) or check the events in one Details journal.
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
    /// Check a journal against this binary without opening a writer.
    Check {
        journal: PathBuf,
        #[arg(long)]
        txid_display: bool,
        /// Check a staged v5 packed journal (live PR5 deploy preflight remains v4-only).
        #[arg(long)]
        v5: bool,
        /// Verify every sealed segment BLAKE3 digest in addition to the active tail and newest footer.
        #[arg(long)]
        full: bool,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Chain {
    Mainnet,
    Testnet,
}

impl Chain {
    fn network(self) -> Network {
        match self {
            Self::Mainnet => Network::Mainnet,
            Self::Testnet => Network::Testnet,
        }
    }
}

#[derive(Default, serde::Serialize)]
struct Counts {
    blocks: u64,
    events: u64,
    records: u64,
    missing_indices: u64,
    node_blocks: u64,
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

fn upgrade_descriptor(source_version: u16) -> Result<&'static JournalUpgrade, BoxError> {
    if source_version == UPGRADE.from {
        Ok(&UPGRADE)
    } else if source_version == V5_UPGRADE.from {
        Ok(&V5_UPGRADE)
    } else {
        Err(format!("no upgrade from journal version {source_version}").into())
    }
}

fn limit(descriptor: &JournalUpgrade, network: Network) -> Result<u64, BoxError> {
    match descriptor.new_data_from {
        Some(Activation::Nu8) => {
            Ok(u64::from(network.nu8_activation().ok_or("unknown NU8 height")?) - 1)
        }
        None => Ok(u64::MAX),
    }
}

fn compare(
    left: &Block,
    right: &Block,
    height: u64,
    require_exact_indices: bool,
) -> Result<(), BoxError> {
    if left.hash != right.hash {
        return Err(format!("block hash differs at {height}").into());
    }
    if left.events != right.events {
        return Err(format!("events differ at {height}").into());
    }
    if left.records != right.records {
        return Err(format!("display records differ at {height}").into());
    }
    if left.transaction_indices.len() != right.transaction_indices.len() {
        return Err(format!("transaction index count differs at {height}").into());
    }
    if require_exact_indices {
        if left.transaction_indices != right.transaction_indices {
            return Err(format!("transaction index differs at {height}").into());
        }
    } else {
        for (a, b) in left
            .transaction_indices
            .iter()
            .zip(&right.transaction_indices)
        {
            if a.is_some() && b.is_some() && a != b {
                return Err(format!("transaction index differs at {height}").into());
            }
        }
    }
    Ok(())
}

fn verify_events(block: &Block, height: u64) -> Result<(), BoxError> {
    let records = block
        .records
        .as_ref()
        .ok_or("re-derivation needs Details records")?;
    // validate_events has already required an event for every indexable
    // input and output. Only eventless records can have an unknown position.
    let indexed = block
        .transaction_indices
        .iter()
        .zip(records)
        .filter_map(|(index, r)| index.map(|i| (i, r)));
    if implied_events(height, indexed)? != block.events {
        return Err(format!("re-derived events differ at {height}").into());
    }
    Ok(())
}

async fn fill_positions(
    block: &mut Block,
    height: u64,
    node: &zakura::NodeClient,
) -> Result<(), BoxError> {
    let fetched = node.fetch_block(height).await?;
    if &fetched.hash() != block.hash.internal_bytes() {
        return Err(format!("node block differs at {height}").into());
    }
    let mut by_id = BTreeMap::new();
    for (index, id) in fetched.txids().into_iter().enumerate() {
        if by_id.insert(id, u16::try_from(index)?).is_some() {
            return Err(format!("duplicate transaction at {height}").into());
        }
    }
    for (position, r) in block
        .transaction_indices
        .iter_mut()
        .zip(block.records.iter().flatten())
    {
        let actual = *by_id
            .get(&r.record.txid.0)
            .ok_or("transaction absent from node block")?;
        if position.replace(actual).is_some_and(|old| old != actual) {
            return Err(format!("node transaction position differs at {height}").into());
        }
    }
    Ok(())
}

fn receipt(
    source: &Snapshot,
    target_version: u16,
    start: u64,
    stop: u64,
    counts: Counts,
    stream_sha256: Option<String>,
) -> Result<serde_json::Value, BoxError> {
    source.check_anchor(stop)?;
    let mut value = serde_json::json!({
        "source_version": source.version(),
        "store_version": target_version,
        "genesis_hash": source.genesis_hash(),
        "details": source.details(),
        "start_height": start,
        "stop_height": stop,
        "terminal_block_hash": source.block_hash_at(stop).unwrap().to_display_hex(),
        "counts": counts,
    });
    if let Some(digest) = stream_sha256 {
        value["stream_sha256"] = digest.into();
    }
    Ok(value)
}

fn ensure_separate_directories(from: &Path, to: &Path) -> Result<(), BoxError> {
    let source_dir = from.canonicalize()?;
    let mut ancestor = to;
    while !ancestor.try_exists()? {
        ancestor = ancestor
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
    }
    if ancestor.canonicalize()?.starts_with(&source_dir)
        || (to.try_exists()? && source_dir.starts_with(to.canonicalize()?))
    {
        return Err("upgrade requires a separate journal".into());
    }
    Ok(())
}

async fn upgrade(
    from: &Path,
    to: &Path,
    network: Network,
    stop: Option<u64>,
    details: bool,
    node: Option<&zakura::NodeClient>,
) -> Result<serde_json::Value, BoxError> {
    let source = Snapshot::open(from)?;
    let descriptor = upgrade_descriptor(source.version())?;
    if let UpgradePath::Rebuild { reason } = descriptor.path {
        return Err(format!("rebuild required: {reason}").into());
    }
    if source.genesis_hash() != hash::display(&network.genesis_hash()) {
        return Err("source journal network mismatch".into());
    }
    if details && !source.details() {
        return Err("missing Details sidecars".into());
    }
    let last = limit(descriptor, network)?;
    let stop = stop.unwrap_or(source.covered_through().ok_or("empty journal")?.min(last));
    if stop > last {
        return Err(format!("convert only through {last}, then resume normal ingest").into());
    }
    let start = source.start_height();
    check_range(&source, start, stop)?;
    ensure_separate_directories(from, to)?;
    if start == 0 && source.block_hash_at(0).unwrap().to_display_hex() != source.genesis_hash() {
        return Err("genesis block differs from journal identity".into());
    }

    if descriptor.to == V5_STORE_VERSION {
        return upgrade_to_v5(&source, to, start, stop, node).await;
    }

    let mut writer = EventStore::open(to, source.genesis_hash(), start)?;
    if writer.covered_through().is_some_and(|h| h > stop) {
        return Err("destination exceeds stop height".into());
    }
    if (writer.blocks_covered() > 0 || to.join(V2X_DIR).try_exists()?)
        && source.details() != to.join(V2X_DIR).try_exists()?
    {
        return Err("journal products differ".into());
    }
    let mut counts = Counts::default();
    let mut repaired = 0u64;
    // Verify committed data before extending an existing destination. A hash
    // alone cannot detect an interrupted copy or incorrect translation.
    if let Some(end) = writer.covered_through() {
        let prefix = Snapshot::open(to)?;
        for h in start..=end {
            let mut block = prefix.block(h)?;
            compare(&source.block(h)?, &block, h, false)?;
            if let Some(node) = node.filter(|_| block.transaction_indices.contains(&None)) {
                fill_positions(&mut block, h, node).await?;
                let indices = block
                    .transaction_indices
                    .iter()
                    .copied()
                    .collect::<Option<Vec<_>>>()
                    .ok_or("incomplete transaction indices")?;
                writer.fill_display_positions(h, block.hash, &indices)?;
                counts.node_blocks += 1;
                repaired += 1;
            }
            counts.add(&block);
        }
    }
    let resume = writer.next_height();
    for h in resume..=stop {
        let mut block = source
            .block(h)
            .map_err(|e| format!("source block {h}: {e}"))?;
        if block.transaction_indices.contains(&None) {
            if let Some(node) = node {
                fill_positions(&mut block, h, node).await?;
                counts.node_blocks += 1;
            }
        }
        if matches!(descriptor.path, UpgradePath::Rederive) {
            let records = block
                .records
                .as_ref()
                .ok_or("re-derivation needs Details")?;
            let positions = block
                .transaction_indices
                .iter()
                .copied()
                .collect::<Option<Vec<_>>>()
                .ok_or("incomplete transaction indices")?;
            block.events = implied_events(h, positions.into_iter().zip(records))?;
        }
        match &block.records {
            None => writer.append_block(h, block.hash, &block.events)?,
            Some(records) => {
                if let Some(indices) = block
                    .transaction_indices
                    .iter()
                    .copied()
                    .collect::<Option<Vec<_>>>()
                {
                    writer.append_indexed_block(h, block.hash, &block.events, records, &indices)?;
                } else {
                    writer.append_block_with_display(h, block.hash, &block.events, records)?;
                }
            }
        }
        counts.add(&block);
        // Match ingest-events' checkpoint interval.
        if (h - resume + 1).is_multiple_of(1_000) || h == stop {
            source.check_anchor(h)?;
            writer.commit()?;
        }
    }
    let mut report = receipt(&source, STORE_VERSION, start, stop, counts, None)?;
    report["resume_height"] = resume.into();
    report["appended_blocks"] = (writer.next_height() - resume).into();
    report["repaired_blocks"] = repaired.into();
    Ok(report)
}

async fn upgrade_to_v5(
    source: &Snapshot,
    to: &Path,
    start: u64,
    stop: u64,
    node: Option<&zakura::NodeClient>,
) -> Result<serde_json::Value, BoxError> {
    let mode = if source.details() {
        JournalMode::FullDetails
    } else {
        JournalMode::EventsOnly
    };
    let mut writer = PackedJournalStore::open(to, source.genesis_hash(), start, mode)?;
    if writer.covered_through().is_some_and(|h| h > stop) {
        return Err("destination exceeds stop height".into());
    }
    let mut counts = Counts::default();
    let mut stream_hasher = Sha256::new();
    let mut content_hasher = Sha256::new();

    if let Some(end) = writer.covered_through() {
        let prefix = Snapshot::open(to)?;
        for h in start..=end {
            let mut src_block = source
                .block(h)
                .map_err(|e| format!("source block {h}: {e}"))?;
            if src_block.transaction_indices.contains(&None) {
                if let Some(node) = node {
                    fill_positions(&mut src_block, h, node).await?;
                    counts.node_blocks += 1;
                } else {
                    return Err(format!(
                        "cannot verify resumed v5 prefix at height {h} with unresolved source transaction indices; pass --zakura-cookie"
                    )
                    .into());
                }
            }
            let existing = prefix.block(h)?;
            compare(&src_block, &existing, h, true)?;
            hash_canonical_block(&mut stream_hasher, h, &existing, true)?;
            hash_canonical_block(&mut content_hasher, h, &existing, false)?;
            counts.add(&existing);
        }
    }

    let resume = writer.next_height();
    for h in resume..=stop {
        let mut block = source
            .block(h)
            .map_err(|e| format!("source block {h}: {e}"))?;
        if block.transaction_indices.contains(&None) {
            if let Some(node) = node {
                fill_positions(&mut block, h, node).await?;
                counts.node_blocks += 1;
            } else {
                return Err(format!(
                    "v5 FullDetails requires complete transaction indices at height {h}; pass --zakura-cookie to resolve missing positions from the node"
                )
                .into());
            }
        }
        match (&block.records, mode) {
            (None, JournalMode::EventsOnly) => {
                writer.append_events_block(h, block.hash, &block.events)?;
            }
            (Some(records), JournalMode::FullDetails) => {
                let indexed: Vec<IndexedDisplayRecord> = block
                    .transaction_indices
                    .iter()
                    .zip(records)
                    .map(|(index, record)| {
                        let tx_index = index
                            .ok_or_else(|| format!("missing transaction index at height {h}"))?;
                        IndexedDisplayRecord::plain(tx_index, record.clone())
                            .map_err(|e| e.to_string())
                    })
                    .collect::<Result<_, _>>()?;
                // Ensure the derived events equal the source events before writing v5.
                let implied = implied_events(
                    h,
                    indexed.iter().map(|entry| (entry.tx_index, &entry.record)),
                )?;
                if implied != block.events {
                    return Err(format!("source events contradict display records at {h}").into());
                }
                writer.append_details_block(h, block.hash, &indexed)?;
            }
            _ => return Err("journal products differ".into()),
        }
        hash_canonical_block(&mut stream_hasher, h, &block, true)?;
        hash_canonical_block(&mut content_hasher, h, &block, false)?;
        counts.add(&block);
        if (h - resume + 1).is_multiple_of(1_000) || h == stop {
            source.check_anchor(h)?;
            writer.commit()?;
        }
    }

    let sealed_segments = writer.verify_sealed_segments()?.len();
    let tail_blocks = writer.verify_active_tail()?;
    let stream_digest = hex::encode(stream_hasher.finalize());
    let content_digest = hex::encode(content_hasher.finalize());
    let mut report = receipt(
        source,
        V5_STORE_VERSION,
        start,
        stop,
        counts,
        Some(stream_digest),
    )?;
    report["content_sha256"] = content_digest.into();
    report["resume_height"] = resume.into();
    report["appended_blocks"] = (writer.next_height() - resume).into();
    report["repaired_blocks"] = 0u64.into();
    report["sealed_segments"] = sealed_segments.into();
    report["verified_tail_blocks"] = tail_blocks.into();
    Ok(report)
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
            let exact = left.version() == other.version();
            compare(&block, &other_block, h, exact)?;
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
    if let Some(ref rc) = right_content_digest {
        if rc != &left_content_digest {
            return Err("canonical content digest mismatch between journals".into());
        }
    }
    if counts.missing_indices == 0 {
        if let Some(ref rs) = right_digest {
            if rs != &left_digest {
                return Err("canonical stream digest mismatch between journals".into());
            }
        }
    }
    let target_version = right.as_ref().map_or(left.version(), Snapshot::version);
    let mut report = receipt(
        &left,
        target_version,
        first,
        last,
        counts,
        Some(left_digest),
    )?;
    report["content_sha256"] = left_content_digest.into();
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

/// Check a staged v5 packed journal read-only (offline preflight for migration).
pub fn check_v5(journal: &Path, details: bool, full: bool) -> Result<serde_json::Value, BoxError> {
    let store = PackedJournalStore::open_existing(journal)?;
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

/// Check the configured live journal before deploy switches the publisher.
///
/// On PR5 live controllers still consume v4 journals, so `--check-journals`
/// enforces v4 strictly and rejects v5 until PR6 cuts the live services over.
pub fn check(journal: &Path, details: bool) -> Result<serde_json::Value, BoxError> {
    let store = EventStore::open_existing(journal).map_err(|e| {
        format!(
            "{}: {e}. For v3 use convert-transparent-journal.yml before deploy",
            journal.display()
        )
    })?;
    // The publisher starts on an empty journal too, so only a covered tip is read.
    let height = store.covered_through();
    if let (true, Some(height)) = (details, height) {
        store.display_at(height)?;
    }
    Ok(serde_json::json!({"store_version": store.version(), "covered_through": height}))
}

pub async fn run(args: Vec<std::ffi::OsString>) -> Result<(), BoxError> {
    let started = std::time::Instant::now();
    let mut report = match Cli::parse_from(args).command {
        Command::Upgrade {
            from,
            to,
            network,
            stop_height,
            txid_display,
            zakura_cookie,
            zakura_rpc_url,
        } => {
            let node = zakura_cookie
                .map(|path| zakura::connect(zakura_rpc_url, path))
                .transpose()?;
            upgrade(
                &from,
                &to,
                network.network(),
                stop_height,
                txid_display,
                node.as_ref(),
            )
            .await?
        }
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
            v5,
            full,
        } => {
            if v5 {
                check_v5(&journal, txid_display, full)?
            } else {
                check(&journal, txid_display)?
            }
        }
    };
    report["elapsed_seconds"] = started.elapsed().as_secs_f64().into();
    println!("{report}");
    Ok(())
}

#[cfg(test)]
mod tests;
