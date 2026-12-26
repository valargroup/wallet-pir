//! Convert and compare committed Transparent journal prefixes.
use crate::ingest::{zakura, BoxError};
use clap::{Parser, Subcommand, ValueEnum};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
use transparent_shared::journal::{
    display_journal::{implied_events, V2X_DIR},
    events::{EventStore, STORE_VERSION},
    upgrade::{Activation, Block, Snapshot, UpgradePath, UPGRADE},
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
        /// Inclusive. Defaults to the last committed block before activation.
        #[arg(long)]
        stop_height: Option<u64>,
        /// Require Details sidecars even if the source copy lost the whole directory.
        #[arg(long)]
        txid_display: bool,
        /// Resolve missing transaction positions from the node only for affected blocks.
        #[arg(long)]
        zakura_cookie: Option<PathBuf>,
        #[arg(long, default_value = "http://127.0.0.1:8232")]
        zakura_rpc_url: String,
    },
    /// Compare two journals or check the events in one Details journal.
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
    /// Check a live journal against this binary without opening a writer.
    Check {
        journal: PathBuf,
        #[arg(long)]
        txid_display: bool,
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
    let store = source.store();
    if start > stop || store.block_at(start).is_none() || store.block_at(stop).is_none() {
        return Err(format!("range {start}..={stop} outside committed journal").into());
    }
    Ok(())
}

fn limit(network: Network) -> Result<u64, BoxError> {
    match UPGRADE.new_data_from {
        Some(Activation::Nu8) => {
            Ok(u64::from(network.nu8_activation().ok_or("unknown NU8 height")?) - 1)
        }
        None => Ok(u64::MAX),
    }
}

fn compare(left: &Block, right: &Block, height: u64) -> Result<(), BoxError> {
    if left.hash != right.hash {
        return Err(format!("block hash differs at {height}").into());
    }
    if left.events != right.events {
        return Err(format!("events differ at {height}").into());
    }
    if left.records != right.records {
        return Err(format!("display records differ at {height}").into());
    }
    for (a, b) in left
        .transaction_indices
        .iter()
        .zip(&right.transaction_indices)
    {
        if a.is_some() && b.is_some() && a != b {
            return Err(format!("transaction index differs at {height}").into());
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
    start: u64,
    stop: u64,
    counts: Counts,
) -> Result<serde_json::Value, BoxError> {
    source.check_anchor(stop)?;
    let store = source.store();
    Ok(serde_json::json!({
        "source_version":store.version(), "store_version":STORE_VERSION,
        "genesis_hash":store.genesis_hash(), "details":source.details(),
        "start_height":start,"stop_height":stop,
        "terminal_block_hash":store.block_at(stop).unwrap().block_hash.to_display_hex(),
        "counts": counts,
    }))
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
    let old = source.store();
    if old.version() != UPGRADE.from || UPGRADE.to != STORE_VERSION {
        return Err("no upgrade from this journal version".into());
    }
    if let UpgradePath::Rebuild { reason } = UPGRADE.path {
        return Err(format!("rebuild required: {reason}").into());
    }
    if old.genesis_hash() != hash::display(&network.genesis_hash()) {
        return Err("source journal network mismatch".into());
    }
    if details && !source.details() {
        return Err("missing Details sidecars".into());
    }
    // History journals keep scripts above the v3 10,000-byte ceiling only in
    // display-v1. A copy that omitted that directory would convert and diff
    // clean while dropping those events.
    if !details && !from.join("display-v1").try_exists()? {
        return Err("missing History sidecars".into());
    }
    let last = limit(network)?;
    let stop = stop.unwrap_or(old.covered_through().ok_or("empty journal")?.min(last));
    if stop > last {
        return Err(format!("convert only through {last}, then resume normal ingest").into());
    }
    let start = old.start_height();
    check_range(&source, start, stop)?;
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
    if start == 0 && old.block_at(0).unwrap().block_hash.to_display_hex() != old.genesis_hash() {
        return Err("genesis block differs from journal identity".into());
    }
    let mut writer = EventStore::open(to, old.genesis_hash(), start)?;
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
            compare(&source.block(h)?, &block, h)?;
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
        if matches!(UPGRADE.path, UpgradePath::Rederive) {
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
    let mut report = receipt(&source, start, stop, counts)?;
    report["resume_height"] = resume.into();
    report["appended_blocks"] = (writer.next_height() - resume).into();
    report["repaired_blocks"] = repaired.into();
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
    let first = start.unwrap_or(left.store().start_height());
    let last = stop.unwrap_or(left.store().covered_through().ok_or("empty journal")?);
    for s in std::iter::once(&left).chain(&right) {
        let store = s.store();
        if store.genesis_hash() != left.store().genesis_hash() || s.details() != left.details() {
            return Err("journal network or product mismatch".into());
        }
        if start.is_none() && store.start_height() != first
            || stop.is_none() && store.covered_through() != Some(last)
        {
            return Err("journal coverage differs".into());
        }
        check_range(s, first, last)?;
    }
    let mut counts = Counts::default();
    for h in first..=last {
        let block = left.block(h).map_err(|e| format!("left block {h}: {e}"))?;
        if let Some(other) = &right {
            compare(
                &block,
                &other
                    .block(h)
                    .map_err(|e| format!("right block {h}: {e}"))?,
                h,
            )?;
        }
        if rederive {
            verify_events(&block, h)?;
        }
        counts.add(&block);
    }
    if let Some(other) = right {
        other.check_anchor(last)?;
    }
    receipt(&left, first, last, counts)
}

/// Check the configured journal before the deploy switches the publisher.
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
    Ok(serde_json::json!({"store_version":store.version(),"covered_through":height}))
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
        } => check(&journal, txid_display)?,
    };
    report["elapsed_seconds"] = started.elapsed().as_secs_f64().into();
    println!("{report}");
    Ok(())
}

#[cfg(test)]
mod tests;
