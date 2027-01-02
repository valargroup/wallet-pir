//! A node with made-up blocks, the service following it, a wallet using the library's client,
//! and a tree hashed apart from the library to check every path against.
#![allow(dead_code, reason = "each test program uses its own part of this")]
use axum::{extract::State, routing::post, Json, Router};
use pir_pipeline::service::Shutdown;
use recovery_witness_publisher::{store::*, Network};
use recovery_witness_shared::{names, Names};
#[path = "../../../../src/pir-query-server/tests/support/status_tls.rs"]
mod tls;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::{task::JoinHandle, time::timeout};
use zakura_pir_client::recovery_witness::{
    transport, CheckedHead, Client, Error, Head, Leaf, LowerSiblings, Pool, TreeState,
};
use zakura_server_chain::{
    hash,
    recovery_witness::{Note, NoteAction},
    testing::{
        recovery_witness::{note_block, orchard_ephemeral_key},
        serve,
    },
};

/// The height of the first block, for Ironwood.
pub const FIRST: u32 = 3_428_143;

struct Block {
    height: u32,
    hash: [u8; 32],
    raw: Vec<u8>,
    /// The tree after this block.
    notes: usize,
    root: [u8; 32],
}

/// The node's chain, and the contents of every note in it.
pub struct Chain {
    pool: Pool,
    first: u32,
    genesis: [u8; 32],
    blocks: Vec<Block>,
    notes: Vec<Note>,
    leaf_hashes: Vec<[u8; 32]>,
    /// Heights of the blocks the service has read.
    pub read: Vec<u32>,
    /// The node reports a tree with this many notes more than its blocks have.
    pub extra_notes: usize,
}

impl Chain {
    fn new(network: &Network, pool: Pool) -> Self {
        Self {
            pool,
            first: network.first_height(pool),
            genesis: network.genesis_hash(),
            blocks: Vec::new(),
            notes: Vec::new(),
            leaf_hashes: Vec::new(),
            read: Vec::new(),
            extra_notes: 0,
        }
    }

    fn tip(&self) -> u32 {
        // Before the first block, the node is still below the pool's activation.
        self.first + self.blocks.len() as u32 - 1
    }

    /// Adds a block with `count` notes that differ for each `branch`.
    pub fn push(&mut self, count: usize, branch: u8) {
        let parent = self.blocks.last().map_or([7; 32], |block| block.hash);
        self.push_after(parent, count, branch);
    }

    /// [`push`](Self::push) with a block that names `parent` as the one before it.
    pub fn push_after(&mut self, parent: [u8; 32], count: usize, branch: u8) {
        let start = self.notes.len();
        self.grow(count, branch);
        let height = self.tip() + 1;
        let (raw, hash) = note_block(height, parent, &self.notes[start..]);
        self.end_block(height, hash, raw);
    }

    /// Adds notes that no block the service reads will hold.
    fn grow(&mut self, count: usize, branch: u8) {
        for position in self.notes.len()..self.notes.len() + count {
            let field = |kind: u8| {
                let parts: [&[u8]; 2] = [&[kind, branch], &position.to_le_bytes()];
                let mut bytes = tree_hash(self.pool, 0, 0, &parts);
                bytes[31] &= 0x3f;
                bytes
            };
            let ciphertext = [branch ^ position as u8; 52];
            let (note, contents) = match self.pool {
                Pool::Sapling => {
                    let (cmu, ephemeral_key) = (field(0), field(1));
                    let note = Note::Sapling {
                        cmu,
                        ephemeral_key,
                        ciphertext,
                    };
                    (note, [&cmu[..], &ephemeral_key, &ciphertext].concat())
                }
                Pool::Orchard => {
                    let (cmx, rho) = (field(0), field(1));
                    let ephemeral_key = orchard_ephemeral_key();
                    let note = Note::Orchard {
                        cmx,
                        rho,
                        ephemeral_key,
                        ciphertext,
                    };
                    (note, [&cmx[..], &rho, &ephemeral_key, &ciphertext].concat())
                }
                Pool::Ironwood => {
                    let (cmx, nullifier) = (field(0), field(1));
                    let note = Note::Ironwood(NoteAction { cmx, nullifier });
                    (note, [cmx, nullifier].concat())
                }
            };
            self.leaf_hashes
                .push(tree_hash(self.pool, 0xff, position, &[&contents]));
            self.notes.push(note);
        }
    }

    fn end_block(&mut self, height: u32, hash: [u8; 32], raw: Vec<u8>) {
        self.blocks.push(Block {
            height,
            hash,
            raw,
            notes: self.notes.len(),
            root: root(self.pool, &self.leaf_hashes),
        });
    }

    /// Keeps the first `blocks` blocks, and replaces the rest with blocks of these sizes.
    pub fn reorg(&mut self, blocks: usize, counts: &[usize], branch: u8) {
        self.blocks.truncate(blocks);
        let notes = self.blocks.last().map_or(0, |block| block.notes);
        self.notes.truncate(notes);
        self.leaf_hashes.truncate(notes);
        for count in counts {
            self.push(*count, branch);
        }
    }

    pub fn notes(&self) -> u32 {
        self.notes.len() as u32
    }

    /// The first and newest note, one in the middle, and those next to the edges of the last
    /// full group and section.
    pub fn interesting(&self) -> BTreeSet<u32> {
        let notes = self.notes();
        let (group, section) = (notes & !0xff, notes & !0xffff);
        [0, notes / 2, notes - 1, group, section]
            .into_iter()
            .chain(
                [group.checked_sub(1), section.checked_sub(1)]
                    .into_iter()
                    .flatten(),
            )
            .filter(|position| *position < notes)
            .collect()
    }
}

/// The root of the tree of all `leaf_hashes`: every level is hashed in full, up to the top.
fn root(pool: Pool, leaf_hashes: &[[u8; 32]]) -> [u8; 32] {
    let levels = if pool == Pool::Ironwood { 32 } else { 27 };
    let mut nodes = leaf_hashes.to_vec();
    for level in 0..levels {
        nodes = nodes
            .chunks(2)
            .enumerate()
            .map(|(index, children)| {
                let position = ((index as u64) << (level + 1)) as usize;
                tree_hash(
                    pool,
                    u32::from(level as u8),
                    position,
                    &[children.as_flattened()],
                )
            })
            .collect();
    }
    nodes.first().copied().unwrap_or_default()
}

/// The hash rule of the tree, written out separately from the library. The salt is the layer and
/// the position of the leftmost leaf below the node.
fn tree_hash(pool: Pool, layer: u32, position: usize, parts: &[&[u8]]) -> [u8; 32] {
    let position = u32::try_from(position).unwrap();
    let salt = [layer.to_le_bytes(), position.to_le_bytes()].concat();
    let mut state = blake2s_simd::Params::new()
        .hash_length(32)
        .personal(match pool {
            Pool::Sapling => b"ZcashSAP",
            Pool::Orchard => b"ZcashORC",
            Pool::Ironwood => b"ZcashIRW",
        })
        .salt(&salt)
        .to_state();
    for part in parts {
        state.update(part);
    }
    *state.finalize().as_array()
}

async fn answer(State(chain): State<Arc<Mutex<Chain>>>, Json(call): Json<Value>) -> Json<Value> {
    let mut chain = chain.lock().unwrap();
    let params = &call["params"];
    let at_height = |chain: &Chain, height: u64| {
        let block = chain.blocks.iter().find(|b| u64::from(b.height) == height);
        block.map(|block| hash::display(&block.hash))
    };
    let result = match call["method"].as_str().unwrap() {
        "getblockcount" => json!(chain.tip()),
        "getblockhash" if params[0] == 0 => {
            json!(hash::display(&chain.genesis))
        }
        "getblockhash" if params[0] == chain.first - 1 => json!(hash::display(&[7; 32])),
        "getblockhash" => json!(at_height(&chain, params[0].as_u64().unwrap())),
        "getblock" => {
            // A block is named by its height or its hash, both as text.
            let name = params[0].as_str().unwrap();
            let block = chain.blocks.iter().find(|block| {
                name.parse() == Ok(block.height) || name == hash::display(&block.hash)
            });
            match (block, params[1].as_u64().unwrap()) {
                (None, _) => Value::Null,
                (Some(block), 1) => {
                    let tree = match chain.pool {
                        Pool::Sapling => "sapling",
                        Pool::Orchard => "orchard",
                        Pool::Ironwood => "ironwood",
                    };
                    json!({"trees": {tree: {"size": block.notes + chain.extra_notes}}})
                }
                (Some(block), _) => {
                    let (height, raw) = (block.height, hex::encode(&block.raw));
                    chain.read.push(height);
                    json!(raw)
                }
            }
        }
        other => panic!("unexpected {other}"),
    };
    Json(match result {
        Value::Null => json!({"result": null, "error": {"code": -8, "message": "no block"}}),
        result => json!({"result": result, "error": null}),
    })
}

/// Building a table uses every core for seconds, so the tests take turns.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A node and, while it runs, the service that follows it.
pub struct World {
    network: Network,
    pool: Pool,
    _turn: tokio::sync::MutexGuard<'static, ()>,
    chain: Arc<Mutex<Chain>>,
    node_url: String,
    _node: JoinHandle<()>,
    pub data: tempfile::TempDir,
    pub origin: String,
    pub provider: String,
    management: String,
    publisher: Option<Service>,
    pub query: Option<Replica>,
    previous: Option<tls::Tls>,
}

impl World {
    /// A node without blocks and the service.
    pub async fn new() -> Self {
        Self::with_old_notes(0).await
    }

    /// A node whose first block holds `count` notes, with a service that has read it before.
    pub async fn with_old_notes(count: usize) -> Self {
        Self::on_network(Network::Mainnet, Pool::Ironwood, count).await
    }

    /// A node without blocks and the service for `pool`.
    pub async fn of(pool: Pool) -> Self {
        Self::on_network(Network::Mainnet, pool, 0).await
    }

    /// The names of the service's routes.
    pub fn names(&self) -> &'static Names {
        names(self.pool)
    }

    pub async fn on_network(network: Network, pool: Pool, count: usize) -> Self {
        let turn = TURN.lock().await;
        let mut chain = Chain::new(&network, pool);
        let data = tempfile::tempdir().unwrap();
        if count > 0 {
            chain.grow(count, 0);
            chain.end_block(chain.first, [9; 32], Vec::new());
            let (mut store, _) = Store::open(
                &data.path().join("journal").join(network.name()),
                chain.first,
            )
            .unwrap();
            let block = StoredBlock {
                height: chain.first,
                hash: [9; 32],
                notes: count as u64,
            };
            store.append(&[block], &chain.leaf_hashes).unwrap();
        }
        let chain = Arc::new(Mutex::new(chain));
        let router = Router::new()
            .route("/", post(answer))
            .with_state(chain.clone());
        let (node_url, node) = serve(router).await;
        let mut world = Self {
            network,
            pool,
            _turn: turn,
            chain,
            node_url,
            _node: node,
            data,
            origin: String::new(),
            provider: format!("http://{}", address()),
            management: format!("http://{}", address()),
            publisher: None,
            query: None,
            previous: None,
        };
        world.start().await;
        world
    }

    pub fn chain(&self) -> MutexGuard<'_, Chain> {
        self.chain.lock().unwrap()
    }
}
type Service = (Shutdown, JoinHandle<pir_publisher::Result<()>>);

fn address() -> std::net::SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

async fn wait_http(url: &str) {
    timeout(Duration::from_secs(10), async {
        while reqwest::get(url).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("host did not start at {url}"));
}

async fn stop((shutdown, task): Service) {
    shutdown.request();
    timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

pub struct Replica {
    pub origin: String,
    pub management: String,
    pub tls: tls::Tls,
    service: Service,
}
impl Replica {
    pub async fn restart_without_current(self, world: &World, name: &str) -> Self {
        stop(self.service).await;
        std::fs::write(&self.tls.control, "malformed-current").unwrap();
        world.start_replica(name, self.tls).await
    }
    pub async fn stop(self) {
        stop(self.service).await;
    }
}

impl World {
    pub async fn replica(&self, name: &str) -> Replica {
        let tls = tls::Tls::with_discovery(&self.provider, &self.management).await;
        self.start_replica(name, tls).await
    }
    /// Pause the second observation, between preparing the table and approving it.
    pub async fn paused_replica(&self, name: &str) -> Replica {
        let tls = tls::Tls::with_discovery(&self.provider, &self.management).await;
        std::fs::write(&tls.control, "pause-activation").unwrap();
        let replica = self.start_replica(name, tls).await;
        let entered = replica.tls.control.with_extension("entered");
        timeout(Duration::from_secs(60), async {
            while !entered.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("replica reached the post-load check");
        replica
    }
    pub async fn start_replica(&self, name: &str, tls: tls::Tls) -> Replica {
        let public = address();
        let management = address();
        let config = serde_json::from_value(json!({
            "management_listen": management,
            "public_listen": public,
            self.names().product: {"enabled": true, "settings": {
                "publisher": tls.origin,
                "publisher_ca": tls.certificate,
                "state_dir": self.data.path().join(name),
                "genesis": self.network.genesis_hash(),
                "network": self.network.name(),
                "activation_height": self.network.first_height(self.pool),
                "poll_seconds": 1
            }}
        }))
        .unwrap();
        let shutdown = Shutdown::default();
        let task = tokio::spawn(pir_query_server::run(config, shutdown.clone()));
        let origin = format!("http://{public}");
        wait_http(&format!("{origin}{}/head", self.names().wallet)).await;
        Replica {
            origin,
            management: format!("http://{management}"),
            tls,
            service: (shutdown, task),
        }
    }

    pub async fn start(&mut self) {
        let bind = self.provider.trim_start_matches("http://");
        let management = self.management.trim_start_matches("http://");
        let config = serde_json::from_value(json!({
            "management_listen": management,
            "chain": {"rpc_url": self.node_url, "no_auth": true, "poll_ms": 50},
            self.names().product: {"enabled": true, "settings": {
                "data_dir": self.data.path().join("journal"),
                "network": match &self.network {
                    Network::Custom { name, genesis, activation_height } => json!({"custom": {
                        "name": name, "genesis": genesis, "activation_height": activation_height
                    }}),
                    _ => json!(self.network.name().to_lowercase()),
                },
                "bind": bind
            }}
        }))
        .unwrap();
        let shutdown = Shutdown::default();
        let task = tokio::spawn(pir_publisher::run(config, shutdown.clone()));
        self.publisher = Some((shutdown, task));
        wait_http(&format!(
            "{}{}current",
            self.provider,
            self.names().provider
        ))
        .await;
        let replica = match self.previous.take() {
            None => self.replica("query").await,
            Some(tls) => self.start_replica("query", tls).await,
        };
        self.origin = replica.origin.clone();
        self.query = Some(replica);
    }
    pub async fn stop(&mut self) {
        let replica = self.query.take().unwrap();
        stop(replica.service).await;
        self.previous = Some(replica.tls);
        stop(self.publisher.take().unwrap()).await;
    }
    pub fn wallet(&self) -> Wallet {
        Wallet {
            network: self.network.name().to_owned(),
            pool: self.pool,
            chain: self.chain.clone(),
            origin: self.origin.clone(),
            http: Http(reqwest::Client::new()),
            stored: BTreeMap::new(),
        }
    }

    /// Waits until the head of the node's newest block is served.
    pub async fn newest_head(&self) -> Head {
        let newest = self.chain().blocks.last().unwrap().hash;
        let wallet = self.wallet();
        let wait = async {
            loop {
                match wallet.head().await {
                    Ok(head) if head.block().block_hash == newest => return head,
                    _ => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            }
        };
        timeout(Duration::from_secs(60), wait)
            .await
            .expect("the newest head is served")
    }

    /// Waits until the service has read the block at `height` a second time, which it does only
    /// if it did not add it the first time. Returns the head it serves then.
    pub async fn head_without(&self, height: u32) -> Head {
        let read = || self.chain().read.iter().filter(|h| **h == height).count();
        let wait = async {
            while read() < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(Duration::from_secs(10), wait)
            .await
            .expect("the block is read again");
        self.wallet().head().await.unwrap()
    }

    /// A new wallet gets the paths of the interesting notes at the newest block.
    pub async fn check_newest(&self) -> Head {
        let head = self.newest_head().await;
        let positions = self.chain().interesting();
        self.wallet().paths(&head, positions).await.unwrap();
        head
    }
}

pub struct Http(pub reqwest::Client);

impl Http {
    async fn body(request: reqwest::RequestBuilder, limit: usize) -> Result<Vec<u8>, Error> {
        let failed = |error: reqwest::Error| Error::Transport(error.to_string());
        let response = request.send().await.map_err(failed)?;
        match response.status() {
            reqwest::StatusCode::OK => {}
            reqwest::StatusCode::GONE => return Err(Error::Revision),
            status => return Err(Error::Transport(status.to_string())),
        }
        let body = response.bytes().await.map_err(failed)?;
        assert!(body.len() <= limit);
        Ok(body.to_vec())
    }
}

impl transport::Transport for Http {
    async fn get(&self, url: &str, limit: usize) -> Result<Vec<u8>, Error> {
        Self::body(self.0.get(url), limit).await
    }

    async fn post(&self, url: &str, body: Vec<u8>, limit: usize) -> Result<Vec<u8>, Error> {
        Self::body(self.0.post(url).body(body), limit).await
    }
}

/// A wallet that owns every note it asks for, and keeps what it downloaded.
pub struct Wallet {
    network: String,
    pool: Pool,
    chain: Arc<Mutex<Chain>>,
    pub origin: String,
    pub http: Http,
    stored: BTreeMap<u32, LowerSiblings>,
}

impl Wallet {
    pub async fn head(&self) -> Result<Head, Error> {
        transport::head(&self.origin, &self.http, &self.network, self.pool).await
    }

    pub fn checked<'a>(&self, head: &'a Head) -> Result<CheckedHead<'a>, Error> {
        let chain = self.chain.lock().unwrap();
        let block = chain
            .blocks
            .iter()
            .find(|block| block.hash == head.block().block_hash)
            .ok_or(Error::Revision)?;
        head.check(&TreeState {
            height: block.height,
            block_hash: block.hash,
            notes: block.notes as u64,
            root: block.root,
        })
        .map_err(|_| Error::Revision)
    }

    pub async fn open<'a>(&self, head: &'a Head) -> Result<Option<Client<'a>>, Error> {
        let checked = self.checked(head)?;
        self.open_checked(&checked).await
    }

    pub async fn open_checked<'a>(
        &self,
        head: &CheckedHead<'a>,
    ) -> Result<Option<Client<'a>>, Error> {
        transport::open(&self.origin, &self.http, head, &self.network).await
    }

    pub fn leaf(&self, position: u32) -> Leaf {
        let note = self.chain.lock().unwrap().notes[position as usize];
        Leaf::from_bytes(self.pool, &note.leaf_bytes()).unwrap()
    }

    /// Gets the paths of the notes at `positions` under `head`, and checks that each leads to
    /// the root of the independent tree. Returns how many notes needed a private query.
    pub async fn paths(&mut self, head: &Head, positions: BTreeSet<u32>) -> Result<usize, Error> {
        let client = self.open(head).await?;
        self.paths_with(head, client.as_ref(), positions).await
    }

    /// [`paths`](Self::paths) with a table opened before.
    pub async fn paths_with(
        &mut self,
        head: &Head,
        client: Option<&Client<'_>>,
        positions: BTreeSet<u32>,
    ) -> Result<usize, Error> {
        let head = self.checked(head)?;
        let needed: Vec<_> = positions
            .iter()
            .copied()
            .filter(|position| {
                let stored = self.stored.get(position);
                head.needs_row(*position, &self.leaf(*position), stored)
                    .unwrap()
            })
            .collect();
        if !needed.is_empty() {
            let group = |position: &u32| head.layout().group_of(*position);
            let client = client.expect("a head with a full group has a table");
            let groups: BTreeSet<_> = needed.iter().map(group).collect();
            let rows = transport::fetch(&self.origin, &self.http, client, groups).await?;
            for position in &needed {
                let row = &rows[&group(position)];
                let siblings = row.siblings(*position, &self.leaf(*position));
                self.stored.insert(*position, siblings.unwrap());
            }
        }
        for position in positions {
            let leaf = self.leaf(position);
            let path = head
                .path(position, &leaf, self.stored.get(&position))
                .unwrap();
            assert_eq!(
                Some(path.root(&leaf).unwrap()),
                head.root(),
                "note {position}"
            );
        }
        Ok(needed.len())
    }
}

impl Drop for World {
    fn drop(&mut self) {
        if let Some(replica) = &self.query {
            replica.service.0.request();
        }
        if let Some((shutdown, _)) = &self.publisher {
            shutdown.request();
        }
    }
}
