//! Runs the note paths service. See the package README.
use anyhow::Context;
use clap::Parser;
use note_paths_server::{Config, KEEP_OLD_TABLES, Network, POLL, run};
use std::net::SocketAddr;
use std::path::PathBuf;
use zakura_server_chain::NodeClient;

/// Follows the chain and serves Ironwood note paths with private queries.
#[derive(Parser)]
struct Args {
    /// Address for the wallets' requests. The service speaks plain HTTP.
    #[arg(long, default_value = "127.0.0.1:8480")]
    listen: SocketAddr,
    /// The node's JSON-RPC endpoint, such as http://127.0.0.1:8232.
    #[arg(long)]
    node_url: String,
    /// The node's RPC cookie file. Leave it out for a node without RPC authentication.
    #[arg(long)]
    node_cookie: Option<PathBuf>,
    /// Directory for the leaf hashes and the list of blocks.
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, value_enum)]
    network: Network,
    /// The first block to read [default: where Ironwood activates]. No earlier block may have
    /// an Ironwood note.
    #[arg(long)]
    start_height: Option<u32>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();
    let config = Config {
        node: NodeClient::new(args.node_url, args.node_cookie.as_deref())?
            .with_request_id("note-paths"),
        data_dir: args.data_dir,
        network: args.network,
        start_height: args
            .start_height
            .unwrap_or_else(|| args.network.chain().ironwood_activation()),
        keep_old_tables: KEEP_OLD_TABLES,
        poll: POLL,
    };
    let listener = tokio::net::TcpListener::bind(args.listen)
        .await
        .with_context(|| format!("cannot listen on {}", args.listen))?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    run(config, listener, async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_network_is_refused() {
        let parse = |network| {
            Args::try_parse_from([
                "note-paths-server",
                "--node-url=http://127.0.0.1:1",
                "--data-dir=data",
                "--network",
                network,
            ])
        };
        assert_eq!(parse("mainnet").unwrap().network, Network::Mainnet);
        assert_eq!(parse("testnet").unwrap().network, Network::Testnet);
        for unknown in ["regtest", "main", ""] {
            assert!(parse(unknown).is_err());
        }
    }
}
