//! What wallets can download and query right now.
use axum::body::Bytes;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use zakura_pir_publisher::note_paths::BlockHash;
use zakura_pir_query_server::note_paths::server::Server;

/// The head of one block, as it is served.
#[derive(Clone)]
pub struct ServedHead {
    pub bytes: Bytes,
    pub height: u32,
    pub block_hash: BlockHash,
    pub notes: u64,
}

struct ServedTable {
    server: Arc<Server>,
    /// When a newer table took its place. `None` for the table the head names.
    replaced: Option<Instant>,
}

#[derive(Default)]
struct State {
    head: Option<ServedHead>,
    tables: Vec<ServedTable>,
}

/// The head, the table it names, and the tables of earlier heads.
///
/// A head and its table change together under one lock, so no wallet sees a head whose table
/// is missing.
pub struct Served {
    state: Mutex<State>,
    keep_old_tables: Duration,
}

impl Served {
    /// Nothing is served yet. A replaced table stays available for `keep_old_tables`.
    pub fn new(keep_old_tables: Duration) -> Self {
        Self {
            state: Mutex::default(),
            keep_old_tables,
        }
    }

    /// The present head, or `None` before the first one and after [`withdraw`](Self::withdraw).
    pub fn head(&self) -> Option<ServedHead> {
        self.state().head.clone()
    }

    /// The table with this ID, if it is still served.
    pub fn table(&self, id: &[u8; 32]) -> Option<Arc<Server>> {
        let state = self.state();
        let table = state.tables.iter().find(|table| table.server.id() == *id)?;
        Some(table.server.clone())
    }

    /// Serves `head` together with the table it names, which is `None` if no group is full.
    pub fn publish(&self, head: ServedHead, table: Option<Arc<Server>>) {
        let mut state = self.state();
        state.head = Some(head);
        for old in &mut state.tables {
            old.replaced.get_or_insert_with(Instant::now);
        }
        if let Some(server) = table {
            state.tables.retain(|old| old.server.id() != server.id());
            state.tables.push(ServedTable {
                server,
                replaced: None,
            });
        }
    }

    /// Stops serving the head and every table with more than `groups` groups, because a reorg
    /// left only the first `groups` groups as they were.
    pub fn withdraw(&self, groups: u32) {
        let mut state = self.state();
        state.head = None;
        state
            .tables
            .retain(|table| table.server.session().manifest.groups <= groups);
    }

    /// The state without the tables whose time is over.
    fn state(&self) -> MutexGuard<'_, State> {
        let mut state = self.state.lock().expect("no code panics while holding it");
        state.tables.retain(|table| {
            table
                .replaced
                .is_none_or(|replaced| replaced.elapsed() < self.keep_old_tables)
        });
        state
    }
}
