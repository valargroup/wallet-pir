//! Check a wallet head or look up a public action on the selected chain.
use clap::Parser;
use serde::Deserialize;
use zakura_pir_client::recovery_witness::Leaf;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    origin: String,
    #[arg(long, default_value = "Mainnet")]
    network: String,
    #[arg(long, conflicts_with = "head_only")]
    fixture: Option<std::path::PathBuf>,
    #[arg(long)]
    head_only: bool,
    /// Derive note zero from the trusted local RPC relay instead of a saved fixture.
    #[arg(long, requires="activation_height", conflicts_with_all=["head_only","fixture"])]
    rpc_url: Option<String>,
    #[arg(long, requires = "rpc_url")]
    activation_height: Option<u32>,
}

#[derive(Deserialize)]
struct Fixture {
    position: u32,
    action: Action,
}

#[derive(Deserialize)]
struct Action {
    cmx: String,
    nullifier: String,
}

async fn first_note(url: String, activation: u32) -> Result<Fixture, Box<dyn std::error::Error>> {
    let rpc = zakura_server_chain::NodeClient::new(url, None)?;
    let mut lo = activation;
    let mut hi = u32::try_from(rpc.tip_height().await?)?;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if rpc.note_block(mid).await?.1 == 0 {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let (block, size) = rpc.note_block(lo).await?;
    if size != block.actions.len() as u64 {
        return Err("first note block disagrees with the source tree".into());
    }
    let note = block.actions.first().ok_or("no Ironwood notes")?;
    Ok(Fixture {
        position: 0,
        action: Action {
            cmx: hex::encode(note.cmx),
            nullifier: hex::encode(note.nullifier),
        },
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    use pir_e2e_tests::recovery_probe::verify_network;
    if args.head_only {
        println!(
            "{}",
            verify_network(&args.origin, &args.network, None).await?
        );
        return Ok(());
    }
    let fixture: Fixture = if let (Some(url), Some(activation)) =
        (args.rpc_url, args.activation_height)
    {
        first_note(url, activation).await?
    } else {
        match args.fixture {
            Some(path) => serde_json::from_slice(&std::fs::read(path)?)?,
            None if args.network == "Mainnet" => serde_json::from_slice(include_bytes!(
                "../../../src/receiver/receiver-indexer/fixtures/mainnet-probe.json"
            ))?,
            None => return Err("supply a public action from this network with --fixture".into()),
        }
    };
    let mut cmx = [0; 32];
    let mut nullifier = [0; 32];
    hex::decode_to_slice(fixture.action.cmx, &mut cmx)?;
    hex::decode_to_slice(fixture.action.nullifier, &mut nullifier)?;
    let leaf = Leaf::ironwood(&cmx, &nullifier);
    match verify_network(&args.origin, &args.network, Some((fixture.position, &leaf))).await {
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
