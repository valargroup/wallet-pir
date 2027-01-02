//! Check that the wallet endpoint can answer an encrypted lookup of a known note.
//! A deployment probe has no independent chain source and cannot prove tip freshness.
use std::time::Duration;
use zakura_pir_client::recovery_witness::{transport, Error, Leaf, Pool, TreeState};

struct Http(reqwest::Client);

fn failure(error: reqwest::Error) -> Error {
    Error::Transport(error.without_url().to_string())
}

async fn read(request: reqwest::RequestBuilder, limit: usize) -> Result<Vec<u8>, Error> {
    let mut response = request.send().await.map_err(failure)?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(Error::Transport(response.status().to_string()));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(failure)? {
        if chunk.len() > limit - bytes.len() {
            return Err(Error::Malformed);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

impl transport::Transport for Http {
    async fn get(&self, url: &str, limit: usize) -> Result<Vec<u8>, Error> {
        read(self.0.get(url), limit).await
    }

    async fn post(&self, url: &str, body: Vec<u8>, limit: usize) -> Result<Vec<u8>, Error> {
        read(self.0.post(url).body(body), limit).await
    }
}

pub async fn verify(
    origin: &str,
    position: u32,
    leaf: &Leaf,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    verify_network(origin, "Mainnet", leaf.pool(), Some((position, leaf))).await
}

pub async fn verify_network(
    origin: &str,
    network: &str,
    pool: Pool,
    note: Option<(u32, &Leaf)>,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let http = Http(
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()?,
    );
    let head = transport::head(origin, &http, network, pool).await?;
    let Some((position, leaf)) = note else {
        let mut hash = head.block().block_hash;
        hash.reverse();
        return Ok(
            serde_json::json!({"height":head.block().height,"hash":hex::encode(hash),"notes":head.notes()}),
        );
    };
    // This deployment probe checks internal consistency for a public fixture.
    // It never supplies a wallet path or attests to a canonical chain.
    let advertised = TreeState {
        height: head.block().height,
        block_hash: head.block().block_hash,
        notes: head.notes(),
        root: head.root().ok_or("empty tree")?,
    };
    let head = head.check(&advertised)?;
    let client = transport::open(origin, &http, &head, network)
        .await?
        .ok_or("no recovery table")?;
    let group = head.layout().group_of(position);
    let rows = transport::fetch(origin, &http, &client, [group]).await?;
    let mismatch = |_| "answer_mismatch";
    let siblings = rows
        .get(&group)
        .ok_or("missing recovery row")?
        .siblings(position, leaf)
        .map_err(mismatch)?;
    let path = head
        .path(position, leaf, Some(&siblings))
        .map_err(mismatch)?;
    if Some(path.root(leaf)?) != head.root() {
        return Err("answer_mismatch".into());
    }
    let block = head.block();
    let mut hash = block.block_hash;
    hash.reverse();
    Ok(
        serde_json::json!({"passed":true,"chain_verified":false,"height":block.height,"hash":hex::encode(hash)}),
    )
}
