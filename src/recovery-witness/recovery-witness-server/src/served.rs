//! What wallets can download and query right now.
use axum::body::Bytes;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::time::Instant;
use zakura_pir_publisher::recovery_witness::BlockHash;
use zakura_pir_query_server::recovery_witness::server::Server;

/// How long a table stays available after a newer one replaced it, for wallets in the middle of
/// a download.
const KEEP_OLD_TABLES: Duration = Duration::from_secs(10 * 60);

/// The head of one block, as it is served.
#[derive(Clone)]
pub struct ServedHead {
    pub bytes: Bytes,
    pub height: u32,
    pub block_hash: BlockHash,
    pub notes: u64,
}

/// A table, and the `server` that answers its queries.
pub struct ServedTable<S = Server> {
    pub id: [u8; 32],
    /// How many full groups it covers.
    pub groups: u32,
    pub server: Arc<S>,
}

struct State<S> {
    head: Option<ServedHead>,
    /// Each with the time when a newer table took its place, which is `None` for the table the
    /// head names.
    tables: Vec<(ServedTable<S>, Option<Instant>)>,
}

/// The head, the table it names, and the tables of earlier heads.
///
/// A head and its table change together under one lock, so no wallet sees a head whose table
/// is missing.
pub struct Served<S = Server> {
    state: Mutex<State<S>>,
}

impl<S> Default for Served<S> {
    /// Nothing is served yet.
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                head: None,
                tables: Vec::new(),
            }),
        }
    }
}

impl<S> Served<S> {
    /// The present head, or `None` before the first one and after [`withdraw`](Self::withdraw).
    pub fn head(&self) -> Option<ServedHead> {
        self.state().head.clone()
    }

    /// The table with this ID, if it is still served.
    pub fn table(&self, id: &[u8; 32]) -> Option<Arc<S>> {
        let state = self.state();
        let (table, _) = state.tables.iter().find(|(table, _)| table.id == *id)?;
        Some(table.server.clone())
    }

    /// Serves `head` together with the table it names, which is `None` if no group is full.
    pub fn publish(&self, head: ServedHead, table: Option<ServedTable<S>>) {
        let mut state = self.state();
        state.head = Some(head);
        for (_, replaced) in &mut state.tables {
            replaced.get_or_insert_with(Instant::now);
        }
        if let Some(table) = table {
            state.tables.retain(|(old, _)| old.id != table.id);
            state.tables.push((table, None));
        }
    }

    /// Stops serving the head and every table with more than `groups` groups, because a reorg
    /// left only the first `groups` groups as they were.
    pub fn withdraw(&self, groups: u32) {
        let mut state = self.state();
        state.head = None;
        state.tables.retain(|(table, _)| table.groups <= groups);
    }

    /// The state without the tables whose time is over.
    fn state(&self) -> MutexGuard<'_, State<S>> {
        let mut state = self.state.lock().expect("no code panics while holding it");
        state.tables.retain(|(_, replaced)| {
            replaced.is_none_or(|replaced| replaced.elapsed() < KEEP_OLD_TABLES)
        });
        state
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Publishes a head that names a table of `groups` groups, whose ID repeats that number.
    fn publish(served: &Served<()>, groups: u8) {
        let head = ServedHead {
            bytes: Bytes::new(),
            height: 0,
            block_hash: [0; 32],
            notes: 0,
        };
        let table = ServedTable {
            id: [groups; 32],
            groups: groups.into(),
            server: Arc::new(()),
        };
        served.publish(head, Some(table));
    }

    fn serves(served: &Served<()>, groups: u8) -> bool {
        served.table(&[groups; 32]).is_some()
    }

    /// The time of a replaced table starts once, although a new head comes with every block.
    #[tokio::test(start_paused = true)]
    async fn a_replaced_table_ends_after_its_time() {
        let served = Served::default();
        publish(&served, 1);
        tokio::time::advance(KEEP_OLD_TABLES).await;
        publish(&served, 2);
        tokio::time::advance(KEEP_OLD_TABLES / 2).await;
        publish(&served, 2);
        assert!(serves(&served, 1));
        tokio::time::advance(KEEP_OLD_TABLES / 2).await;
        assert!(!serves(&served, 1));
        assert!(serves(&served, 2));
    }

    #[test]
    fn a_reorg_withdraws_the_head_and_the_tables_it_changed() {
        let served = Served::default();
        publish(&served, 1);
        publish(&served, 2);
        served.withdraw(1);
        assert!(served.head().is_none());
        assert!(serves(&served, 1));
        assert!(!serves(&served, 2));
    }
}
