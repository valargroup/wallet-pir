//! Deterministic Transparent journal write, footprint, and scan benchmark.
//!
//! Usage:
//!   journal_bench --work DIR --blocks 2000 [--day mainnet-day.jsonl] [--out report.json]

use clap::{Parser, ValueEnum};
use std::path::PathBuf;
use transparent_tools::journal_bench::{
    run_event_store_benchmark, run_packed_journal_benchmark, BlockSource,
};

#[derive(Clone, Copy, ValueEnum)]
enum Engine {
    V4,
    V5,
}

#[derive(Parser)]
#[command(
    name = "journal_bench",
    about = "Benchmark Transparent journal write, disk footprint, and warm/cold scan cost"
)]
struct Cli {
    /// Working directory where the benchmark journal is created.
    #[arg(long)]
    work: PathBuf,
    /// Optional decompressed `mainnet-day.jsonl`; uses deterministic synthetic blocks when omitted.
    #[arg(long)]
    day: Option<PathBuf>,
    /// Journal storage engine to benchmark.
    #[arg(long, value_enum, default_value_t = Engine::V5)]
    engine: Engine,
    /// Number of contiguous blocks to append and scan.
    #[arg(long, default_value_t = 2_000)]
    blocks: u64,
    /// Blocks between durable `commit()` calls.
    #[arg(long, default_value_t = 1_000)]
    commit_every: u64,
    /// Optional path to write the JSON report.
    #[arg(long)]
    out: Option<PathBuf>,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let source = match &cli.day {
        Some(path) => BlockSource::load_mainnet_day(path)?,
        None => BlockSource::synthetic(),
    };
    let journal_dir = cli.work.join("journal");
    let report = match cli.engine {
        Engine::V4 => {
            run_event_store_benchmark(&source, &journal_dir, cli.blocks, cli.commit_every)?
        }
        Engine::V5 => {
            run_packed_journal_benchmark(&source, &journal_dir, cli.blocks, cli.commit_every)?
        }
    };
    let json = serde_json::to_string_pretty(&report)?;
    if let Some(out) = &cli.out {
        std::fs::write(out, &json)?;
    }
    println!("{json}");
    Ok(())
}
