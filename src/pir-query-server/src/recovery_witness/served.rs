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
pub(super) struct Served(Mutex<Vec<(View, Option<Instant>)>>);
impl Served {
    fn state(&self) -> MutexGuard<'_, Vec<(View, Option<Instant>)>> {
        let mut state = self.0.lock().unwrap();
        state.retain(|(_, replaced)| replaced.is_none_or(|start| start.elapsed() < RETENTION));
        state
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
        state.push((view, None));
    }
    pub fn revoke(&self) -> Vec<ViewIdentity> {
        self.state().drain(..).map(|(v, _)| v.id).collect()
    }
    pub fn invalidate(&self, ids: &[ViewIdentity]) {
        self.state().retain(|(v, _)| !ids.contains(&v.id));
    }
}
