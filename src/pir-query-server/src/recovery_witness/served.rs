//! Publish a complete local snapshot under one lock. Retain at most one view
//! per table even when many consecutive heads refer to it.
//!
//! Apart from the views, the last prepared table stays in memory, but is not served. After a
//! reorganization withdraws every view, the next one usually has the same rows, and can then
//! be served at once.
use axum::body::Bytes;
use pir_publication::ViewIdentity;
use recovery_witness_shared::{
    protocol::{Error, Pool},
    Rows, Subject, RETENTION,
};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::time::Instant;
use zakura_pir_query_server::recovery_witness::server::{Server, SetServer};

pub(super) struct Table {
    pub rows: Rows,
    pub server: Evaluator,
}
/// One table for Ironwood, a table set for Sapling and Orchard.
pub(super) enum Evaluator {
    Table(Server),
    Set(SetServer),
}
impl Evaluator {
    pub fn id(&self) -> [u8; 32] {
        match self {
            Self::Table(table) => table.id(),
            Self::Set(set) => set.id(),
        }
    }
    pub fn session_file(&self) -> Vec<u8> {
        match self {
            Self::Table(table) => table.session_file(),
            Self::Set(set) => set.session_file(),
        }
    }
    pub fn respond(&self, body: &[u8]) -> Result<Vec<u8>, Error> {
        match self {
            Self::Table(table) => table.respond(body),
            Self::Set(set) => set.respond(body),
        }
    }
}
#[derive(Clone)]
pub(super) struct View {
    pub id: ViewIdentity,
    pub block: Subject,
    pub notes: u64,
    pub bytes: Bytes,
    pub table: Option<Arc<Table>>,
}

pub(super) struct Served {
    pub pool: Pool,
    views: Mutex<Vec<(View, Option<Instant>)>>,
    prepared: Mutex<Option<Arc<Table>>>,
    pub stats: Mutex<recovery_witness_shared::metrics::Metrics>,
}
impl Served {
    pub fn new(pool: Pool) -> Self {
        Self {
            pool,
            views: Mutex::default(),
            prepared: Mutex::default(),
            stats: Mutex::default(),
        }
    }
    /// The last table prepared here, whether or not it may still be served.
    pub fn prepared(&self) -> Option<Arc<Table>> {
        self.prepared.lock().unwrap().clone()
    }
    pub fn keep_prepared(&self, table: &Arc<Table>) {
        *self.prepared.lock().unwrap() = Some(table.clone());
    }
    fn state(&self) -> MutexGuard<'_, Vec<(View, Option<Instant>)>> {
        let mut state = self.views.lock().unwrap();
        state.retain(|(_, replaced)| replaced.is_none_or(|start| start.elapsed() < RETENTION));
        state
    }
    pub fn metrics(&self) -> serde_json::Value {
        let state = self.state();
        let block = state
            .iter()
            .find(|(_, t)| t.is_none())
            .map(|(v, _)| v.block);
        self.stats.lock().unwrap().snapshot(block, None, self.pool)
    }
    pub fn head(&self) -> Option<View> {
        self.state()
            .iter()
            .find(|(_, time)| time.is_none())
            .map(|(v, _)| v.clone())
    }
    pub fn table(&self, id: &[u8; 32]) -> Option<Arc<Table>> {
        self.state()
            .iter()
            .filter_map(|(v, _)| v.table.as_ref())
            .find(|t| t.server.id() == *id)
            .cloned()
    }
    pub fn live(&self, table: &Arc<Table>) -> bool {
        self.table(&table.server.id())
            .is_some_and(|active| Arc::ptr_eq(table, &active))
    }
    pub fn subjects(&self) -> Vec<(ViewIdentity, Subject)> {
        self.state().iter().map(|(v, _)| (v.id, v.block)).collect()
    }
    pub fn publish(&self, view: View) {
        let mut state = self.state();
        let next = view.table.as_ref().map(|t| t.server.id());
        state.retain(|(v, _)| {
            v.table
                .as_ref()
                .is_some_and(|t| Some(t.server.id()) != next)
        });
        for (_, time) in state.iter_mut() {
            time.get_or_insert_with(Instant::now);
        }
        self.stats.lock().unwrap().advance(
            view.notes,
            view.table.as_ref().map_or(0, |t| t.rows.bytes()),
        );
        state.push((view, None));
    }
    pub fn revoke(&self) -> Vec<ViewIdentity> {
        let mut state = self.state();
        if !state.is_empty() {
            self.stats.lock().unwrap().withdrawals += 1;
        }
        state.drain(..).map(|(v, _)| v.id).collect()
    }
    pub fn invalidate(&self, ids: &[ViewIdentity]) {
        self.state().retain(|(v, _)| !ids.contains(&v.id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pir_publication::ObjectReference;
    use recovery_witness_shared::{protocol, RowData};
    use std::time::Duration;
    use zakura_pir_publisher::recovery_witness::NoteTree;

    #[tokio::test(start_paused = true)]
    async fn replacement_expires_once_and_withdrawal_fences_in_flight_work() {
        let mut tree = NoteTree::new("Mainnet", Pool::Ironwood).unwrap();
        tree.append(0, &[[7; 32]; 256]).unwrap();
        let built = tree.rows().unwrap().build().unwrap();
        let table = built.table();
        let active = Arc::new(Table {
            rows: Rows {
                manifest: table.manifest.encode().unwrap(),
                data: RowData::Table(ObjectReference::for_bytes(&table.data)),
            },
            server: Evaluator::Table(
                Server::new(protocol::Table {
                    manifest: table.manifest.clone(),
                    data: table.data.clone(),
                })
                .unwrap(),
            ),
        });
        let view = |n, table| View {
            id: ViewIdentity([n; 32]),
            block: (u32::from(n), [n; 32]),
            notes: 256,
            bytes: Bytes::new(),
            table,
        };
        let served = Served::new(Pool::Ironwood);
        served.publish(view(1, Some(active.clone())));
        served.publish(view(2, Some(active.clone())));
        assert_eq!(served.subjects().len(), 1);
        let in_flight = served.table(&active.server.id()).unwrap();
        served.publish(view(3, None));
        tokio::time::advance(Duration::from_secs(599)).await;
        assert!(served.live(&in_flight));
        served.publish(view(4, None));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!served.live(&in_flight));

        served.publish(view(5, Some(active.clone())));
        served.invalidate(&[ViewIdentity([5; 32])]);
        assert!(served.head().is_none());
        assert!(!served.live(&active));
    }
}
