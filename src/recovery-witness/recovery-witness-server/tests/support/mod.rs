//! A node with made-up blocks, the service following it, a wallet using the library's client,
//! and a tree hashed apart from the library to check every path against.
#![allow(dead_code, reason = "each test program uses its own part of this")]
use axum::{Json, Router, extract::State, routing::post};
use recovery_witness_server::{Config, Network, run, store::*};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle, time::timeout};
use zakura_pir_client::recovery_witness::{
    Client, Error, Head, Leaf, LowerSiblings, Pool, TreeState, transport,
};
use zakura_server_chain::{
    NodeClient, hash,
    recovery_witness::NoteAction,
    testing::{recovery_witness::note_block, serve},
};

/// The height of the first block.
pub const FIRST: u32 = 3_428_143;
const NETWORK: &str = "Mainnet";

struct Block {
    height: u32,
    hash: [u8; 32],
    raw: Vec<u8>,
    /// The tree after this block.
    notes: usize,
    root: [u8; 32],
}

/// The node's chain, and the contents of every note in it.
#[derive(Default)]
pub struct Chain {
    blocks: Vec<Block>,
    notes: Vec<NoteAction>,
    leaf_hashes: Vec<[u8; 32]>,
    /// Heights of the blocks the service has read.
    pub read: Vec<u32>,
    /// The node reports a tree with this many notes more than its blocks have.
    pub extra_notes: usize,
}

impl Chain {
    fn tip(&self) -> u32 {
        // Before the first block, the node is still below the Ironwood activation.
        FIRST + self.blocks.len() as u32 - 1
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
                let mut bytes = tree_hash(0, 0, &[&[kind, branch], &position.to_le_bytes()]);
                bytes[31] &= 0x3f;
                bytes
            };
            let note = NoteAction {
                cmx: field(0),
                nullifier: field(1),
            };
            self.leaf_hashes
                .push(tree_hash(0xff, position, &[&note.cmx, &note.nullifier]));
            self.notes.push(note);
        }
    }

    fn end_block(&mut self, height: u32, hash: [u8; 32], raw: Vec<u8>) {
        self.blocks.push(Block {
            height,
            hash,
            raw,
            notes: self.notes.len(),
            root: root(&self.leaf_hashes),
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

/// The root of the tree of all `leaf_hashes`: every level is hashed in full, up to level 32.
fn root(leaf_hashes: &[[u8; 32]]) -> [u8; 32] {
    let mut nodes = leaf_hashes.to_vec();
    for level in 0..32u8 {
        nodes = nodes
            .chunks(2)
            .enumerate()
            .map(|(index, children)| {
                let position = ((index as u64) << (level + 1)) as usize;
                tree_hash(level.into(), position, &[children.as_flattened()])
            })
            .collect();
    }
    nodes.first().copied().unwrap_or_default()
}

/// The hash rule of the tree, written out separately from the library. The salt is the layer and
/// the position of the leftmost leaf below the node.
fn tree_hash(layer: u32, position: usize, parts: &[&[u8]]) -> [u8; 32] {
    let position = u32::try_from(position).unwrap();
    let salt = [layer.to_le_bytes(), position.to_le_bytes()].concat();
    let mut state = blake2s_simd::Params::new()
        .hash_length(32)
        .personal(b"ZcashIRW")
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
            json!(hash::display(&Network::Mainnet.chain().genesis_hash()))
        }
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
                    json!({"trees": {"ironwood": {"size": block.notes + chain.extra_notes}}})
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
    _turn: tokio::sync::MutexGuard<'static, ()>,
    chain: Arc<Mutex<Chain>>,
    node_url: String,
    _node: JoinHandle<()>,
    pub data: tempfile::TempDir,
    pub origin: String,
    service: Option<(oneshot::Sender<()>, JoinHandle<anyhow::Result<()>>)>,
}

impl World {
    /// A node without blocks and the service.
    pub async fn new() -> Self {
        Self::with_old_notes(0).await
    }

    /// A node whose first block holds `count` notes, with a service that has read it before.
    pub async fn with_old_notes(count: usize) -> Self {
        let turn = TURN.lock().await;
        let mut chain = Chain::default();
        let data = tempfile::tempdir().unwrap();
        if count > 0 {
            chain.grow(count, 0);
            chain.end_block(FIRST, [9; 32], Vec::new());
            let (mut store, _) = Store::open(&data.path().join(NETWORK), FIRST).unwrap();
            let block = StoredBlock {
                height: FIRST,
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
            _turn: turn,
            chain,
            node_url,
            _node: node,
            data,
            origin: String::new(),
            service: None,
        };
        world.start().await;
        world
    }

    pub fn chain(&self) -> MutexGuard<'_, Chain> {
        self.chain.lock().unwrap()
    }

    pub async fn start(&mut self) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        self.origin = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel();
        let service = run(self.config(Network::Mainnet), listener, async {
            let _ = stopped.await;
        });
        self.service = Some((stop, tokio::spawn(service)));
    }

    pub fn config(&self, network: Network) -> Config {
        Config {
            node: NodeClient::new(self.node_url.clone(), None).unwrap(),
            data_dir: self.data.path().to_owned(),
            network,
            start_height: FIRST,
            poll: Duration::from_millis(20),
        }
    }

    /// Stops the service at once, wherever it is.
    pub async fn stop(&mut self) {
        let (stop, service) = self.service.take().unwrap();
        stop.send(()).unwrap();
        let ended = timeout(Duration::from_secs(5), service).await;
        ended.expect("nothing keeps it running").unwrap().unwrap();
    }

    pub fn wallet(&self) -> Wallet {
        Wallet {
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
    chain: Arc<Mutex<Chain>>,
    pub origin: String,
    pub http: Http,
    stored: BTreeMap<u32, LowerSiblings>,
}

impl Wallet {
    pub async fn head(&self) -> Result<Head, Error> {
        transport::head(&self.origin, &self.http, NETWORK, Pool::Ironwood).await
    }

    pub async fn open(&self, head: &Head) -> Result<Option<Client>, Error> {
        transport::open(&self.origin, &self.http, head, NETWORK).await
    }

    fn leaf(&self, position: u32) -> Leaf {
        let note = self.chain.lock().unwrap().notes[position as usize];
        Leaf::ironwood(&note.cmx, &note.nullifier)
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
        client: Option<&Client>,
        positions: BTreeSet<u32>,
    ) -> Result<usize, Error> {
        let trusted = {
            let chain = self.chain.lock().unwrap();
            let mut blocks = chain.blocks.iter();
            let block = blocks
                .find(|block| block.hash == head.block().block_hash)
                .expect("the head is for a block of the chain");
            TreeState {
                height: block.height,
                block_hash: block.hash,
                notes: block.notes as u64,
                root: block.root,
            }
        };
        head.check(&trusted).expect("the head is the node's tree");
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
                let siblings = head.check_row(*position, &self.leaf(*position), row);
                self.stored.insert(*position, siblings.unwrap());
            }
        }
        for position in positions {
            let leaf = self.leaf(position);
            let path = head
                .path(position, &leaf, self.stored.get(&position))
                .unwrap();
            assert_eq!(path.root(&leaf).unwrap(), trusted.root, "note {position}");
        }
        Ok(needed.len())
    }
}
