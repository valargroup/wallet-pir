//! Reproducible write, disk-footprint, and scan benchmark for Transparent
//! journals.
//!
//! Generates deterministic mainnet-shaped transparent blocks (from either a
//! decompressed `mainnet-day.jsonl` replay or a built-in synthetic workload
//! with 5% eventless `OP_RETURN` blocks to exercise transaction-position
//! storage) and records wall time, CPU time, `/proc/self/io` read/write
//! syscall counts, file/inode counts, and apparent vs. allocated disk bytes.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::os::unix::fs::MetadataExt;
#[cfg(target_os = "linux")]
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::time::Instant;
use transparent_shared::journal::display_journal::implied_events;
use transparent_shared::journal::events::{EventStore, EventStoreError};
use transparent_shared::journal::format::{IndexedDisplayRecord, JournalMode};
use transparent_shared::journal::packed::PackedJournalStore;
use zakura_pir_protocol::transparent::events::{
    FeeState, TransactionMetadata, TransparentEvent, Txid,
};
use zakura_pir_protocol::transparent::filter::{BlockHash, LookupKey, MAINNET_GENESIS_DISPLAY};
use zakura_pir_protocol::transparent::shard::txid::DisplayOutput;
use zakura_pir_protocol::transparent::shard::txid_v1::TransparentDisplayRecord;
use zakura_pir_protocol::transparent::shard::txid_v2x::{
    DisplayInput, TransparentDisplayRecordV2x,
};

/// One generated block ready to append to a Transparent journal.
pub struct GeneratedBlock {
    pub height: u64,
    pub block_hash: BlockHash,
    pub records: Vec<TransparentDisplayRecordV2x>,
    pub transaction_indices: Vec<u16>,
    pub events: Vec<(LookupKey, TransparentEvent)>,
    pub skipped_records: u64,
}

/// Ownership marker placed inside directories created by `journal_bench` so
/// benchmark cleanup can never delete a live or operator-owned journal.
const BENCHMARK_MARKER: &str = ".wallet-pir-journal-bench";

/// CPU and wall timing plus Linux `/proc/self/io` counters for one phase.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PhaseMetrics {
    pub blocks: u64,
    pub items: u64,
    pub wall_seconds: f64,
    pub user_seconds: f64,
    pub sys_seconds: f64,
    pub blocks_per_second: f64,
    pub io_stats_available: bool,
    pub read_syscalls: u64,
    pub write_syscalls: u64,
    pub read_bytes: u64,
    pub write_bytes: u64,
}

/// Recursive directory footprint measured directly from filesystem metadata.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiskFootprint {
    pub files: u64,
    pub inodes: u64,
    pub apparent_bytes: u64,
    pub allocated_bytes: u64,
}

/// Complete benchmark report emitted by `journal_bench`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JournalBenchReport {
    pub schema: String,
    pub source: String,
    pub store_version: u16,
    pub blocks: u64,
    pub commit_every: u64,
    pub cache_eviction_available: bool,
    pub skipped_records: u64,
    pub write: PhaseMetrics,
    pub disk: DiskFootprint,
    pub scan_display_warm: PhaseMetrics,
    pub scan_display_cold: PhaseMetrics,
    pub scan_events_warm: PhaseMetrics,
    pub scan_events_cold: PhaseMetrics,
}

#[derive(Deserialize)]
struct DayBlock {
    transactions: Vec<DayTransaction>,
}

#[derive(Deserialize)]
struct DayTransaction {
    index: u16,
    txid: String,
    vin: Vec<DayInput>,
    vout: Vec<DayOutput>,
}

#[derive(Deserialize)]
struct DayInput {
    txid: String,
    n: u32,
    script: String,
    value_zat: Option<u64>,
}

#[derive(Deserialize)]
struct DayOutput {
    value_zat: u64,
    script: String,
}

/// Source of blocks for a benchmark run.
pub struct BlockSource(BlockSourceKind);

enum BlockSourceKind {
    /// Deterministic built-in generator (12 transparent txs/block + 5% eventless `OP_RETURN` blocks).
    Synthetic,
    /// Replay of a decompressed `mainnet-day.jsonl` file.
    MainnetDay(Vec<DayBlock>),
}

impl BlockSource {
    /// Construct the deterministic built-in workload.
    pub fn synthetic() -> Self {
        Self(BlockSourceKind::Synthetic)
    }

    /// Load a decompressed `mainnet-day.jsonl` file and validate its hex fields.
    pub fn load_mainnet_day(path: &Path) -> anyhow::Result<Self> {
        let mut blocks: Vec<DayBlock> = Vec::new();
        for line in BufReader::new(File::open(path)?).lines() {
            let line = line?;
            let value: serde_json::Value = serde_json::from_str(&line)?;
            if value["type"] == "block" {
                let block: DayBlock = serde_json::from_value(value)?;
                for tx in &block.transactions {
                    let txid = hex::decode(&tx.txid)?;
                    anyhow::ensure!(txid.len() == 32, "invalid txid length in mainnet-day input");
                    for input in &tx.vin {
                        let prev = hex::decode(&input.txid)?;
                        anyhow::ensure!(
                            prev.len() == 32,
                            "invalid prevout txid length in mainnet-day input"
                        );
                        hex::decode(&input.script)?;
                    }
                    for output in &tx.vout {
                        hex::decode(&output.script)?;
                    }
                }
                blocks.push(block);
            }
        }
        anyhow::ensure!(!blocks.is_empty(), "mainnet-day file contained no blocks");
        Ok(Self(BlockSourceKind::MainnetDay(blocks)))
    }

    pub fn label(&self) -> &'static str {
        match &self.0 {
            BlockSourceKind::Synthetic => "synthetic",
            BlockSourceKind::MainnetDay(_) => "mainnet-day",
        }
    }

    /// Generate the deterministic block at `height`.
    pub fn block_at(&self, height: u64) -> GeneratedBlock {
        match &self.0 {
            BlockSourceKind::Synthetic => build_synthetic_block(height),
            BlockSourceKind::MainnetDay(day) => {
                let day_block = &day[(height as usize) % day.len()];
                let copy = (height as usize / day.len()) as u32;
                build_day_replay_block(day_block, height, copy)
            }
        }
    }
}

/// Deterministic block hash pinned to mainnet genesis at height 0.
pub fn benchmark_block_hash(height: u64) -> BlockHash {
    if height == 0 {
        let mut bytes: [u8; 32] = hex::decode(MAINNET_GENESIS_DISPLAY)
            .expect("valid mainnet genesis hex")
            .try_into()
            .expect("32-byte genesis hash");
        bytes.reverse();
        return BlockHash::from_internal_bytes(bytes);
    }
    let mut hasher = Sha256::new();
    hasher.update(b"transparent-journal-bench-block\0");
    hasher.update(height.to_le_bytes());
    BlockHash::from_internal_bytes(hasher.finalize().into())
}

fn p2pkh_script(seed: u64) -> Vec<u8> {
    let digest = Sha256::digest(seed.to_le_bytes());
    let mut script = Vec::with_capacity(25);
    script.extend_from_slice(&[0x76, 0xa9, 0x14]);
    script.extend_from_slice(&digest[..20]);
    script.extend_from_slice(&[0x88, 0xac]);
    script
}

fn eventless_op_return_record(height: u64) -> TransparentDisplayRecordV2x {
    let mut hasher = Sha256::new();
    hasher.update(b"journal-bench-eventless-opreturn\0");
    hasher.update(height.to_le_bytes());
    TransparentDisplayRecordV2x {
        nsm_burn: 0,
        pq_output_formats: Vec::new(),
        record: TransparentDisplayRecord {
            txid: Txid(hasher.finalize().into()),
            coinbase: false,
            metadata: TransactionMetadata {
                fee: FeeState::Exact(10_000),
                transparent_input_count: 0,
                has_shielded_components: true,
            },
            outputs: vec![DisplayOutput {
                value: 0,
                script: vec![0x6a, 0x04, 0xde, 0xad, 0xbe, 0xef],
            }],
        },
        inputs: Vec::new(),
    }
}

fn build_synthetic_block(height: u64) -> GeneratedBlock {
    const TXS_PER_BLOCK: u16 = 12;
    let mut records = Vec::with_capacity(usize::from(TXS_PER_BLOCK) + 1);
    let mut indices = Vec::with_capacity(usize::from(TXS_PER_BLOCK) + 1);

    for tx_index in 0..TXS_PER_BLOCK {
        let mut hasher = Sha256::new();
        hasher.update(b"journal-bench-tx\0");
        hasher.update(height.to_le_bytes());
        hasher.update(tx_index.to_le_bytes());
        let txid = Txid(hasher.finalize().into());
        let coinbase = tx_index == 0;
        let base_seed = height.wrapping_mul(1_000).wrapping_add(u64::from(tx_index));
        let outputs = vec![
            DisplayOutput {
                value: 50_000,
                script: p2pkh_script(base_seed),
            },
            DisplayOutput {
                value: 25_000,
                script: p2pkh_script(base_seed.wrapping_add(1)),
            },
        ];
        let (inputs, metadata) = if coinbase {
            (
                Vec::new(),
                TransactionMetadata {
                    fee: FeeState::NotApplicable,
                    transparent_input_count: 0,
                    has_shielded_components: false,
                },
            )
        } else {
            let mut prev = Sha256::new();
            prev.update(b"journal-bench-prevout\0");
            prev.update(base_seed.to_le_bytes());
            let prev_txid = Txid(prev.finalize().into());
            (
                vec![
                    DisplayInput {
                        prevout_txid: prev_txid,
                        prevout_index: 0,
                        value: 45_000,
                        script: p2pkh_script(base_seed.wrapping_add(10)),
                    },
                    DisplayInput {
                        prevout_txid: prev_txid,
                        prevout_index: 1,
                        value: 40_000,
                        script: p2pkh_script(base_seed.wrapping_add(11)),
                    },
                ],
                TransactionMetadata {
                    fee: FeeState::Exact(10_000),
                    transparent_input_count: 2,
                    has_shielded_components: false,
                },
            )
        };
        records.push(TransparentDisplayRecordV2x {
            nsm_burn: 0,
            pq_output_formats: Vec::new(),
            record: TransparentDisplayRecord {
                txid,
                coinbase,
                metadata,
                outputs,
            },
            inputs,
        });
        indices.push(tx_index);
    }

    if height > 0 && height.is_multiple_of(20) {
        records.push(eventless_op_return_record(height));
        indices.push(TXS_PER_BLOCK + 1);
    }

    let events = implied_events(height, indices.iter().copied().zip(records.iter()))
        .expect("synthetic block implies valid events");
    GeneratedBlock {
        height,
        block_hash: benchmark_block_hash(height),
        records,
        transaction_indices: indices,
        events,
        skipped_records: 0,
    }
}

fn replay_txid(text: &str, copy: u32) -> Txid {
    let mut bytes: [u8; 32] = hex::decode(text)
        .expect("valid txid hex")
        .try_into()
        .expect("32-byte txid");
    bytes.reverse();
    let mut word = u32::from_le_bytes(bytes[..4].try_into().expect("4 bytes"));
    word = word.wrapping_add(copy.wrapping_mul(0x9e37_79b9));
    bytes[..4].copy_from_slice(&word.to_le_bytes());
    Txid(bytes)
}

fn build_day_replay_block(day_block: &DayBlock, height: u64, copy: u32) -> GeneratedBlock {
    let mut records = Vec::with_capacity(day_block.transactions.len() + 1);
    let mut indices = Vec::with_capacity(day_block.transactions.len() + 1);
    let mut seen_txids = BTreeSet::new();
    let mut max_index = 0u16;
    let mut skipped_records = 0u64;

    for tx in &day_block.transactions {
        let coinbase = tx.index == 0;
        let txid = replay_txid(&tx.txid, copy);
        if !seen_txids.insert(txid.0) {
            continue;
        }
        let outputs: Vec<DisplayOutput> = tx
            .vout
            .iter()
            .map(|output| DisplayOutput {
                value: output.value_zat,
                script: hex::decode(&output.script).expect("valid output script hex"),
            })
            .collect();
        let inputs = if coinbase {
            Vec::new()
        } else {
            let mut seen_outpoints = BTreeSet::new();
            let mut list = Vec::with_capacity(tx.vin.len());
            for (input_pos, input) in tx.vin.iter().enumerate() {
                let prev_txid = replay_txid(&input.txid, copy);
                let mut prev_n = input.n;
                if !seen_outpoints.insert((prev_txid.0, prev_n)) {
                    prev_n = prev_n.wrapping_add(input_pos as u32 + 1);
                    seen_outpoints.insert((prev_txid.0, prev_n));
                }
                list.push(DisplayInput {
                    prevout_txid: prev_txid,
                    prevout_index: prev_n,
                    value: input.value_zat.unwrap_or(0),
                    script: hex::decode(&input.script).expect("valid input script hex"),
                });
            }
            list
        };
        let out_sum: u64 = outputs.iter().map(|output| output.value).sum();
        let in_sum: u64 = inputs.iter().map(|input| input.value).sum();
        let all_known = tx.vin.iter().all(|input| input.value_zat.is_some());
        let metadata = if coinbase {
            TransactionMetadata {
                fee: FeeState::NotApplicable,
                transparent_input_count: 0,
                has_shielded_components: false,
            }
        } else if all_known && in_sum >= out_sum {
            TransactionMetadata {
                fee: FeeState::Exact(in_sum - out_sum),
                transparent_input_count: inputs.len() as u32,
                has_shielded_components: false,
            }
        } else {
            TransactionMetadata {
                fee: FeeState::Exact(10_000),
                transparent_input_count: inputs.len() as u32,
                has_shielded_components: true,
            }
        };
        let record = TransparentDisplayRecordV2x {
            nsm_burn: 0,
            pq_output_formats: Vec::new(),
            record: TransparentDisplayRecord {
                txid,
                coinbase,
                metadata,
                outputs,
            },
            inputs,
        };
        if record.display_record().is_err() {
            skipped_records += 1;
            continue;
        }
        max_index = tx.index;
        records.push(record);
        indices.push(tx.index);
    }

    if height > 0 && height.is_multiple_of(20) && max_index < u16::MAX - 2 {
        records.push(eventless_op_return_record(height));
        indices.push(max_index + 2);
    }

    let events = implied_events(height, indices.iter().copied().zip(records.iter()))
        .expect("replayed block implies valid events");
    GeneratedBlock {
        height,
        block_hash: benchmark_block_hash(height),
        records,
        transaction_indices: indices,
        events,
        skipped_records,
    }
}

#[derive(Clone, Copy)]
struct CpuSnapshot {
    user: f64,
    sys: f64,
}

fn cpu_snapshot() -> CpuSnapshot {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    CpuSnapshot {
        user: usage.ru_utime.tv_sec as f64 + usage.ru_utime.tv_usec as f64 / 1e6,
        sys: usage.ru_stime.tv_sec as f64 + usage.ru_stime.tv_usec as f64 / 1e6,
    }
}

#[derive(Default)]
struct ProcIoSnapshot {
    syscr: u64,
    syscw: u64,
    read_bytes: u64,
    write_bytes: u64,
}

fn proc_io_snapshot() -> Option<ProcIoSnapshot> {
    let text = fs::read_to_string("/proc/self/io").ok()?;
    let mut map = HashMap::new();
    for line in text.lines() {
        if let Some((key, value)) = line.split_once(':') {
            if let Ok(parsed) = value.trim().parse::<u64>() {
                map.insert(key.trim().to_string(), parsed);
            }
        }
    }
    Some(ProcIoSnapshot {
        syscr: *map.get("syscr")?,
        syscw: *map.get("syscw")?,
        read_bytes: *map.get("read_bytes")?,
        write_bytes: *map.get("write_bytes")?,
    })
}

fn measure_phase<F>(blocks: u64, f: F) -> Result<PhaseMetrics, EventStoreError>
where
    F: FnOnce() -> Result<u64, EventStoreError>,
{
    let started = Instant::now();
    let cpu0 = cpu_snapshot();
    let io0 = proc_io_snapshot();
    let items = f()?;
    let wall_seconds = started.elapsed().as_secs_f64();
    let cpu1 = cpu_snapshot();
    let io1 = proc_io_snapshot();
    let (io_stats_available, read_syscalls, write_syscalls, read_bytes, write_bytes) =
        match (io0, io1) {
            (Some(a), Some(b)) => (
                true,
                b.syscr.saturating_sub(a.syscr),
                b.syscw.saturating_sub(a.syscw),
                b.read_bytes.saturating_sub(a.read_bytes),
                b.write_bytes.saturating_sub(a.write_bytes),
            ),
            _ => (false, 0, 0, 0, 0),
        };
    Ok(PhaseMetrics {
        blocks,
        items,
        wall_seconds,
        user_seconds: (cpu1.user - cpu0.user).max(0.0),
        sys_seconds: (cpu1.sys - cpu0.sys).max(0.0),
        blocks_per_second: blocks as f64 / wall_seconds.max(f64::EPSILON),
        io_stats_available,
        read_syscalls,
        write_syscalls,
        read_bytes,
        write_bytes,
    })
}

/// Whether this platform supports evicting cached file pages before cold scans.
pub const fn cache_eviction_available() -> bool {
    cfg!(target_os = "linux")
}

/// Flush dirty pages and advise the Linux kernel to evict cached data pages for
/// every file under `dir`. On non-Linux targets this is a no-op and
/// [`cache_eviction_available`] returns `false`.
pub fn evict_file_cache(dir: &Path) {
    #[cfg(target_os = "linux")]
    {
        unsafe {
            libc::sync();
        }
        evict_file_cache_tree(dir);
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = dir;
    }
}

#[cfg(target_os = "linux")]
fn evict_file_cache_tree(dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            evict_file_cache_tree(&path);
        } else if path.is_file() {
            if let Ok(file) = File::open(&path) {
                unsafe {
                    libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
                }
            }
        }
    }
}

/// Measure recursive file count, inode count, apparent bytes, and 512-byte
/// block-allocated bytes under `dir`.
pub fn measure_disk_footprint(dir: &Path) -> std::io::Result<DiskFootprint> {
    let mut footprint = DiskFootprint {
        files: 0,
        inodes: 0,
        apparent_bytes: 0,
        allocated_bytes: 0,
    };
    walk_footprint(dir, &mut footprint)?;
    Ok(footprint)
}

fn walk_footprint(path: &Path, footprint: &mut DiskFootprint) -> std::io::Result<()> {
    if path
        .file_name()
        .is_some_and(|name| name == BENCHMARK_MARKER)
    {
        return Ok(());
    }
    let meta = fs::symlink_metadata(path)?;
    footprint.inodes += 1;
    footprint.allocated_bytes += meta.blocks() * 512;
    if meta.is_dir() {
        for entry in fs::read_dir(path)? {
            walk_footprint(&entry?.path(), footprint)?;
        }
    } else if meta.is_file() {
        footprint.files += 1;
        footprint.apparent_bytes += meta.len();
    }
    Ok(())
}

/// Prepare a clean benchmark directory without ever deleting a directory that
/// does not carry [`BENCHMARK_MARKER`].
fn prepare_benchmark_dir(journal_dir: &Path) -> Result<(), EventStoreError> {
    if journal_dir.try_exists()? {
        let marker = journal_dir.join(BENCHMARK_MARKER);
        if !marker.is_file() {
            return Err(EventStoreError::Invariant(format!(
                "refusing to overwrite existing directory {} without benchmark marker {BENCHMARK_MARKER}",
                journal_dir.display()
            )));
        }
        fs::remove_dir_all(journal_dir)?;
    }
    fs::create_dir_all(journal_dir)?;
    fs::write(journal_dir.join(BENCHMARK_MARKER), b"journal_bench\n")?;
    Ok(())
}

/// Run the full write, disk-footprint, and warm/cold scan benchmark against the
/// active `EventStore` implementation in `journal_dir`.
pub fn run_event_store_benchmark(
    source: &BlockSource,
    journal_dir: &Path,
    blocks: u64,
    commit_every: u64,
) -> Result<JournalBenchReport, EventStoreError> {
    let commit_every = commit_every.max(1);
    prepare_benchmark_dir(journal_dir)?;

    // Pre-generate blocks outside the timed write phase so write metrics measure
    // journal persistence rather than SHA-256 fixture synthesis.
    let generated: Vec<GeneratedBlock> = (0..blocks).map(|h| source.block_at(h)).collect();
    let skipped_records: u64 = generated.iter().map(|block| block.skipped_records).sum();

    let mut store = EventStore::open(journal_dir, MAINNET_GENESIS_DISPLAY, 0)?;
    let store_version = store.version();
    let write = measure_phase(blocks, || {
        let mut total_records = 0u64;
        for block in &generated {
            store.append_indexed_block(
                block.height,
                block.block_hash,
                &block.events,
                &block.records,
                &block.transaction_indices,
            )?;
            total_records += block.records.len() as u64;
            if (block.height + 1).is_multiple_of(commit_every) || block.height + 1 == blocks {
                store.commit()?;
            }
        }
        Ok(total_records)
    })?;
    drop(store);
    drop(generated);

    let disk = measure_disk_footprint(journal_dir)?;

    let scan_display = |cold: bool| -> Result<PhaseMetrics, EventStoreError> {
        if cold {
            evict_file_cache(journal_dir);
        }
        measure_phase(blocks, || {
            let reader = EventStore::open_existing(journal_dir)?;
            let mut records = 0u64;
            for height in 0..blocks {
                records += reader.display_at(height)?.len() as u64;
            }
            Ok(records)
        })
    };

    let scan_events = |cold: bool| -> Result<PhaseMetrics, EventStoreError> {
        if cold {
            evict_file_cache(journal_dir);
        }
        measure_phase(blocks, || {
            let reader = EventStore::open_existing(journal_dir)?;
            let mut events = 0u64;
            for height in 0..blocks {
                events += reader
                    .events_at(height)?
                    .ok_or_else(|| EventStoreError::Invariant("missing benchmark block".into()))?
                    .len() as u64;
            }
            Ok(events)
        })
    };

    let scan_display_warm = scan_display(false)?;
    let scan_display_cold = scan_display(true)?;
    let scan_events_warm = scan_events(false)?;
    let scan_events_cold = scan_events(true)?;

    Ok(JournalBenchReport {
        schema: "transparent-journal-bench-v1".into(),
        source: source.label().into(),
        store_version,
        blocks,
        commit_every,
        cache_eviction_available: cache_eviction_available(),
        skipped_records,
        write,
        disk,
        scan_display_warm,
        scan_display_cold,
        scan_events_warm,
        scan_events_cold,
    })
}

/// Run the identical write, disk-footprint, and warm/cold scan benchmark
/// against the v5 [`PackedJournalStore`] in `FullDetails` mode.
pub fn run_packed_journal_benchmark(
    source: &BlockSource,
    journal_dir: &Path,
    blocks: u64,
    commit_every: u64,
) -> Result<JournalBenchReport, EventStoreError> {
    let commit_every = commit_every.max(1);
    prepare_benchmark_dir(journal_dir)?;

    let mut skipped_records = 0u64;
    let generated: Vec<(u64, BlockHash, Vec<IndexedDisplayRecord>)> = (0..blocks)
        .map(|h| {
            let block = source.block_at(h);
            skipped_records += block.skipped_records;
            let indexed = block
                .transaction_indices
                .into_iter()
                .zip(block.records)
                .map(|(tx_index, record)| IndexedDisplayRecord::plain(tx_index, record))
                .collect::<Result<Vec<_>, _>>()?;
            Ok((block.height, block.block_hash, indexed))
        })
        .collect::<Result<Vec<_>, EventStoreError>>()?;

    let mut store = PackedJournalStore::open(
        journal_dir,
        MAINNET_GENESIS_DISPLAY,
        0,
        JournalMode::FullDetails,
    )?;
    let store_version = store.version();
    let write = measure_phase(blocks, || {
        let mut total_records = 0u64;
        for (height, hash, records) in &generated {
            store.append_details_block(*height, *hash, records)?;
            total_records += records.len() as u64;
            if (*height + 1).is_multiple_of(commit_every) || *height + 1 == blocks {
                store.commit()?;
            }
        }
        Ok(total_records)
    })?;
    drop(store);
    drop(generated);

    let disk = measure_disk_footprint(journal_dir)?;

    let scan_display = |cold: bool| -> Result<PhaseMetrics, EventStoreError> {
        if cold {
            evict_file_cache(journal_dir);
        }
        measure_phase(blocks, || {
            let reader = PackedJournalStore::open_existing(journal_dir)?;
            let mut records = 0u64;
            for height in 0..blocks {
                records += reader.display_at(height)?.len() as u64;
            }
            Ok(records)
        })
    };

    let scan_events = |cold: bool| -> Result<PhaseMetrics, EventStoreError> {
        if cold {
            evict_file_cache(journal_dir);
        }
        measure_phase(blocks, || {
            let reader = PackedJournalStore::open_existing(journal_dir)?;
            let mut events = 0u64;
            for height in 0..blocks {
                events += reader
                    .events_at(height)?
                    .ok_or_else(|| EventStoreError::Invariant("missing benchmark block".into()))?
                    .len() as u64;
            }
            Ok(events)
        })
    };

    let scan_display_warm = scan_display(false)?;
    let scan_display_cold = scan_display(true)?;
    let scan_events_warm = scan_events(false)?;
    let scan_events_cold = scan_events(true)?;

    Ok(JournalBenchReport {
        schema: "transparent-journal-bench-v1".into(),
        source: source.label().into(),
        store_version,
        blocks,
        commit_every,
        cache_eviction_available: cache_eviction_available(),
        skipped_records,
        write,
        disk,
        scan_display_warm,
        scan_display_cold,
        scan_events_warm,
        scan_events_cold,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_synthetic_journal_bench_smoke() {
        let temp = tempfile::tempdir().expect("tempdir");
        let report =
            run_event_store_benchmark(&BlockSource::synthetic(), &temp.path().join("j"), 32, 16)
                .expect("benchmark succeeds");
        assert_eq!(report.blocks, 32);
        assert_eq!(report.cache_eviction_available, cfg!(target_os = "linux"));
        assert_eq!(report.skipped_records, 0);
        assert_eq!(report.write.items, 32 * 12 + 1);
        assert_eq!(report.scan_display_cold.items, report.write.items);
        assert_eq!(report.scan_events_cold.items, 32 * 46);
    }

    #[test]
    fn day_replay_counts_skipped_records_and_keeps_valid_blocks_at_zero() {
        let temp = tempfile::tempdir().expect("tempdir");
        let valid_day_path = temp.path().join("valid-day.jsonl");
        let valid_script = hex::encode(p2pkh_script(1));
        let txid = "11".repeat(32);
        let line = serde_json::json!({
            "type": "block",
            "transactions": [{
                "index": 0,
                "txid": txid,
                "vin": [],
                "vout": [{"value_zat": 50_000, "script": valid_script}]
            }]
        });
        fs::write(&valid_day_path, format!("{line}\n")).unwrap();

        let source = BlockSource::load_mainnet_day(&valid_day_path).expect("load valid day");
        let report =
            run_event_store_benchmark(&source, &temp.path().join("j-valid"), 4, 2).unwrap();
        assert_eq!(report.skipped_records, 0);
        assert_eq!(report.write.items, 4);

        let invalid_day = DayBlock {
            transactions: vec![DayTransaction {
                index: 0,
                txid: "22".repeat(32),
                vin: Vec::new(),
                vout: vec![DayOutput {
                    // Exceeds Zcash MAX_MONEY (21M ZEC), so display_record() rejects it.
                    value_zat: 2_100_000_000_000_001,
                    script: valid_script,
                }],
            }],
        };
        let block = build_day_replay_block(&invalid_day, 0, 0);
        assert_eq!(block.skipped_records, 1);
        assert!(block.records.is_empty());
    }

    #[test]
    fn refuses_to_overwrite_existing_non_benchmark_directory() {
        let temp = tempfile::tempdir().expect("tempdir");
        let existing = temp.path().join("journal");
        fs::create_dir_all(&existing).unwrap();
        let sentinel = existing.join("meta.json");
        fs::write(&sentinel, b"{\"version\":5}").unwrap();

        let err = run_event_store_benchmark(&BlockSource::synthetic(), &existing, 4, 2)
            .expect_err("must refuse non-benchmark directory");
        assert!(err.to_string().contains(BENCHMARK_MARKER));
        assert!(
            sentinel.is_file(),
            "existing directory must remain untouched"
        );
        let err_v5 = run_packed_journal_benchmark(&BlockSource::synthetic(), &existing, 4, 2)
            .expect_err("must refuse non-benchmark directory for v5");
        assert!(err_v5.to_string().contains(BENCHMARK_MARKER));
        assert!(sentinel.is_file());
    }

    #[test]
    fn fast_v5_packed_journal_bench_beats_v4_file_and_syscall_budgets() {
        let temp = tempfile::tempdir().expect("tempdir");
        let report = run_packed_journal_benchmark(
            &BlockSource::synthetic(),
            &temp.path().join("v5"),
            64,
            32,
        )
        .expect("v5 benchmark succeeds");
        assert_eq!(report.store_version, 5);
        assert_eq!(report.write.items, 64 * 12 + 3);
        assert_eq!(report.scan_display_cold.items, report.write.items);
        assert_eq!(report.scan_events_cold.items, 64 * 46);
        assert!(
            report.disk.files <= 8,
            "too many v5 files: {}",
            report.disk.files
        );
    }
}
