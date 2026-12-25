//! Publish a complete local snapshot under one lock. Retain at most one view
//! per table even when many consecutive heads refer to it.
use axum::body::Bytes;
use pir_publication::ViewIdentity;
use recovery_witness_shared::{Rows, Subject, RETENTION};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::time::Instant;
use zakura_pir_query_server::recovery_witness::server::Server;

pub(super) struct Table {
    pub rows: Rows,
    pub server: Server,
}
#[derive(Clone)]
pub(super) struct View {
    pub id: ViewIdentity,
    pub block: Subject,
    pub notes: u64,
    pub bytes: Bytes,
    pub table: Option<Arc<Table>>,
}

#[derive(Default)]
pub(super) struct Served {
    views: Mutex<Vec<(View, Option<Instant>)>>,
    pub stats: Mutex<recovery_witness_shared::metrics::Metrics>,
}
impl Served {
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
        self.stats.lock().unwrap().snapshot(block, None)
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
            view.table.as_ref().map_or(0, |t| t.rows.data.bytes),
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
    use recovery_witness_shared::protocol::{self, Pool};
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
                data: ObjectReference::for_bytes(&table.data),
            },
            server: Server::new(protocol::Table {
                manifest: table.manifest.clone(),
                data: table.data.clone(),
            })
            .unwrap(),
        });
        let view = |n, table| View {
            id: ViewIdentity([n; 32]),
            block: (u32::from(n), [n; 32]),
            notes: 256,
            bytes: Bytes::new(),
            table,
        };
        let served = Served::default();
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
