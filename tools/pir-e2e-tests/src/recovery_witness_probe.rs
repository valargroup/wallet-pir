//! Check a wallet head or look up a public note on the selected chain.
use clap::Parser;
use serde::Deserialize;
use zakura_pir_client::recovery_witness::{Leaf, Pool};
use zakura_server_chain::recovery_witness::NotePool;

#[derive(Clone, Copy, clap::ValueEnum)]
enum PoolArg {
    Sapling,
    Orchard,
    Ironwood,
}

impl PoolArg {
    fn pools(self) -> (Pool, NotePool) {
        match self {
            Self::Sapling => (Pool::Sapling, NotePool::Sapling),
            Self::Orchard => (Pool::Orchard, NotePool::Orchard),
            Self::Ironwood => (Pool::Ironwood, NotePool::Ironwood),
        }
    }
}

#[derive(Parser)]
struct Args {
    #[arg(long)]
    origin: String,
    #[arg(long, default_value = "Mainnet")]
    network: String,
    #[arg(long, value_enum, default_value = "ironwood")]
    pool: PoolArg,
    #[arg(long, conflicts_with = "head_only")]
    fixture: Option<std::path::PathBuf>,
    #[arg(long)]
    head_only: bool,
    /// Derive note zero from the trusted local RPC relay instead of a saved fixture.
    #[arg(long, requires="activation_height", conflicts_with_all=["head_only","fixture"])]
    rpc_url: Option<String>,
    /// The first block that can add a note to the pool.
    #[arg(long, requires = "rpc_url")]
    activation_height: Option<u32>,
}

/// A public note: the contents of its leaf in hex, or the two parts of an Ironwood one.
#[derive(Deserialize)]
struct Fixture {
    position: u32,
    leaf: Option<String>,
    action: Option<Action>,
}

impl Fixture {
    fn leaf(&self, pool: Pool) -> Result<Leaf, Box<dyn std::error::Error>> {
        let contents = match (&self.leaf, &self.action) {
            (Some(leaf), None) => leaf.clone(),
            (None, Some(action)) => format!("{}{}", action.cmx, action.nullifier),
            _ => return Err("a fixture has either a leaf or an action".into()),
        };
        Ok(Leaf::from_bytes(pool, &hex::decode(contents)?)?)
    }
}

#[derive(Deserialize)]
struct Action {
    cmx: String,
    nullifier: String,
}

async fn first_note(
    url: String,
    activation: u32,
    pool: NotePool,
) -> Result<Fixture, Box<dyn std::error::Error>> {
    let rpc = zakura_server_chain::NodeClient::new(url, None)?;
    let mut lo = activation;
    let mut hi = u32::try_from(rpc.tip_height().await?)?;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if rpc.note_block(mid, pool).await?.1 == 0 {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let (block, size) = rpc.note_block(lo, pool).await?;
    if size != block.notes.len() as u64 {
        return Err("first note block disagrees with the source tree".into());
    }
    let note = block.notes.first().ok_or("the pool has no notes")?;
    Ok(Fixture {
        position: 0,
        leaf: Some(hex::encode(note.leaf_bytes())),
        action: None,
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    use pir_e2e_tests::recovery_probe::verify_network;
    let (pool, note_pool) = args.pool.pools();
    if args.head_only {
        println!(
            "{}",
            verify_network(&args.origin, &args.network, pool, None).await?
        );
        return Ok(());
    }
    let fixture: Fixture =
        if let (Some(url), Some(activation)) = (args.rpc_url, args.activation_height) {
            first_note(url, activation, note_pool).await?
        } else {
            match args.fixture {
                Some(path) => serde_json::from_slice(&std::fs::read(path)?)?,
                None if args.network == "Mainnet" => serde_json::from_slice(match args.pool {
                    PoolArg::Ironwood => {
                        include_bytes!(
                            "../../../src/receiver/receiver-indexer/fixtures/mainnet-probe.json"
                        )
                    }
                    PoolArg::Sapling => &include_bytes!("../fixtures/recovery-sapling.json")[..],
                    PoolArg::Orchard => include_bytes!("../fixtures/recovery-orchard.json"),
                })?,
                None => return Err("supply a public note from this network with --fixture".into()),
            }
        };
    let leaf = fixture.leaf(pool)?;
    let note = Some((fixture.position, &leaf));
    match verify_network(&args.origin, &args.network, pool, note).await {
        Ok(report) => {
            println!("{report}");
            Ok(())
        }
        Err(e) => {
            let category = if e.to_string() == "answer_mismatch" {
                "answer_mismatch"
            } else {
                "request_failed"
            };
            println!(
                "{}",
                serde_json::json!({"passed":false,"category":category})
            );
            Err(category.into())
        }
    }
}
