//! Reuse Receiver's public Mainnet action without contacting the chain node.
use clap::Parser;
use serde::Deserialize;
use zakura_pir_client::recovery_witness::Leaf;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    origin: String,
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let fixture: Fixture = serde_json::from_slice(include_bytes!(
        "../../../src/receiver/receiver-indexer/fixtures/mainnet-probe.json"
    ))?;
    let mut cmx = [0; 32];
    let mut nullifier = [0; 32];
    hex::decode_to_slice(fixture.action.cmx, &mut cmx)?;
    hex::decode_to_slice(fixture.action.nullifier, &mut nullifier)?;
    let leaf = Leaf::ironwood(&cmx, &nullifier);
    match pir_e2e_tests::recovery_probe::verify(&args.origin, fixture.position, &leaf).await {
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
