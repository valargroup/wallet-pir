//! Reports what a v5 packed-segment Transparent journal holds, without changing it.
//!
//! Opened through the read-only path, which is also what publication uses, so
//! the figures here are exactly what a publish would see. Given a node source,
//! it also confirms the journal's first, last and optional anchor hashes
//! against the node, and reports the node's tip.

use zakura_pir_publisher::transparent::filter as transparent_filter;

use clap::Parser;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use transparent_publisher::ingest::state::StateReader;
use transparent_publisher::ingest::zakura::NodeClient;
use transparent_shared::journal::packed::PackedJournalStore;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Parser)]
#[command(
    name = "journal-inventory",
    about = "Describe a v5 packed-segment event journal read-only"
)]
struct Cli {
    #[arg(long, default_value = "./transparent-event-data")]
    data_dir: PathBuf,
    /// A height whose hash the record should carry and confirm.
    #[arg(long)]
    anchor_height: Option<u64>,
    /// The node's `[state] cache_dir`; confirms hashes from its RocksDB.
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long, default_value = "http://127.0.0.1:8232")]
    zakura_rpc_url: String,
    /// RPC cookie; confirms hashes over RPC when `--state-dir` is not given.
    #[arg(long)]
    zakura_cookie: Option<PathBuf>,
    #[arg(long)]
    out: Option<PathBuf>,
    #[arg(long)]
    source_sha: Option<String>,
}

/// Hashes by height from whichever node interface is configured.
enum Node {
    State(Box<StateReader>),
    Rpc(tokio::runtime::Runtime, NodeClient),
    None,
}

impl Node {
    fn hash(&self, height: u64) -> Result<Option<String>, BoxError> {
        Ok(match self {
            Node::State(reader) => Some(reader.block_hash(height)?),
            Node::Rpc(runtime, client) => {
                Some(runtime.block_on(client.block_hash_display(height))?)
            }
            Node::None => None,
        })
    }
    fn tip(&self) -> Result<Option<u64>, BoxError> {
        Ok(match self {
            Node::State(reader) => Some(reader.tip_height()?),
            Node::Rpc(runtime, client) => Some(runtime.block_on(client.tip_height())?),
            Node::None => None,
        })
    }
    fn label(&self) -> &'static str {
        match self {
            Node::State(_) => "state",
            Node::Rpc(..) => "rpc",
            Node::None => "none",
        }
    }
}

fn v5_files_summary(dir: &Path, store: &PackedJournalStore) -> Result<serde_json::Value, BoxError> {
    let blocks_idx_meta = std::fs::metadata(dir.join("blocks.idx"))?;
    let blocks_idx_bytes = blocks_idx_meta.len();
    let blocks_idx_allocated = blocks_idx_meta.blocks() * 512;
    let cp = store.checkpoint();
    let mut segment_files = 0u64;
    let mut segments_bytes = 0u64;
    let mut segments_allocated_bytes = 0u64;
    let seg_dir = dir.join("segments");
    if seg_dir.try_exists()? {
        for entry in std::fs::read_dir(&seg_dir)? {
            let entry = entry?;
            let meta = entry.metadata()?;
            if meta.is_file() {
                segment_files += 1;
                segments_bytes += meta.len();
                segments_allocated_bytes += meta.blocks() * 512;
            }
        }
    }
    Ok(serde_json::json!({
        "mode": store.mode(),
        "segment_blocks": store.segment_blocks(),
        "sealed_segments": store.sealed_segment_count(),
        "records_stored": store.records_stored(),
        "blocks_idx_bytes": blocks_idx_bytes,
        "blocks_idx_allocated_bytes": blocks_idx_allocated,
        "segment_files": segment_files,
        "segments_bytes": segments_bytes,
        "segments_allocated_bytes": segments_allocated_bytes,
        "checkpoint": {
            "generation": cp.generation,
            "blocks_bytes": cp.blocks_len,
            "tail_segment_id": cp.tail_segment_id,
            "tail_segment_bytes": cp.tail_segment_len,
        },
        "uncommitted_block_bytes": blocks_idx_bytes.saturating_sub(cp.blocks_len),
    }))
}

fn main() -> Result<(), BoxError> {
    let cli = Cli::parse();
    let dir = &cli.data_dir;
    let store = PackedJournalStore::open_existing(dir)?;

    let mut superseded: Vec<String> = std::fs::read_dir(dir)?
        .filter_map(Result::ok)
        .filter(|entry| entry.path().is_dir())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with("superseded"))
        .collect();
    superseded.sort();

    let node = match (&cli.state_dir, &cli.zakura_cookie) {
        (Some(state), _) => Node::State(Box::new(StateReader::open(
            state,
            zakura_server_chain::Network::Mainnet,
        )?)),
        (None, Some(cookie)) => Node::Rpc(
            tokio::runtime::Runtime::new()?,
            transparent_publisher::ingest::zakura::connect(&cli.zakura_rpc_url, cookie)?,
        ),
        (None, None) => Node::None,
    };

    let mut confirmations = Vec::new();
    let mut mismatches = 0;
    let mut confirm = |label: &str, height: u64| -> Result<(), BoxError> {
        let journal = store
            .block_at(height)
            .map(|entry| entry.block_hash.to_display_hex());
        let node_hash = node.hash(height)?;
        let agrees = match (&journal, &node_hash) {
            (Some(a), Some(b)) => Some(a == b),
            _ => None,
        };
        if agrees == Some(false) {
            mismatches += 1;
        }
        confirmations.push(serde_json::json!({
            "label": label,
            "height": height,
            "journal_hash": journal,
            "node_hash": node_hash,
            "agrees": agrees,
        }));
        Ok(())
    };
    confirm("start", store.start_height())?;
    if let Some(covered) = store.covered_through() {
        confirm("covered_through", covered)?;
    }
    if let Some(anchor) = cli.anchor_height {
        confirm("anchor", anchor)?;
    }
    let genesis_agrees = node.hash(0)?.map(|hash| hash == store.genesis_hash());
    if genesis_agrees == Some(false) {
        mismatches += 1;
    }

    let files = v5_files_summary(dir, &store)?;
    let record = serde_json::json!({
        "schema": "transparent-journal-inventory-v1",
        "generated_at": chrono::Utc::now().to_rfc3339(),
        "tool_sha": cli.source_sha,
        "data_dir": dir,
        "store_version": store.version(),
        "open": "PackedJournalStore::open_existing (read-only; the uncommitted tail is ignored)",
        "network": transparent_filter::NETWORK,
        "genesis_hash": store.genesis_hash(),
        "genesis_agrees_with_node": genesis_agrees,
        "start_height": store.start_height(),
        "covered_through": store.covered_through(),
        "next_height": store.next_height(),
        "blocks_covered": store.blocks_covered(),
        "events_stored": store.events_stored(),
        "files": files,
        "superseded_directories": superseded,
        "node": {
            "source": node.label(),
            "tip_height": node.tip()?,
        },
        "confirmations": confirmations,
        "mismatches": mismatches,
    });
    let bytes = serde_json::to_vec_pretty(&record)?;
    match &cli.out {
        Some(path) => std::fs::write(path, &bytes)?,
        None => println!("{}", String::from_utf8(bytes)?),
    }
    if mismatches > 0 {
        return Err(format!("{mismatches} hash confirmation(s) disagree with the node").into());
    }
    Ok(())
}
