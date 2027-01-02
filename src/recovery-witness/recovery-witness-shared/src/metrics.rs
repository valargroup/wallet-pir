//! Process totals for the operator listener. Never record request data.
use serde::Serialize;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
fn now() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

#[derive(Default, Serialize)]
pub struct Timing {
    count: u64,
    seconds: f64,
    // Cumulative counts at 10, 50, 100, 250, 500, 1000 and 5000 ms.
    buckets: [u64; 7],
}
impl Timing {
    pub fn record(&mut self, elapsed: Duration) {
        self.count += 1;
        self.seconds += elapsed.as_secs_f64();
        for (bucket, ms) in self
            .buckets
            .iter_mut()
            .zip([10, 50, 100, 250, 500, 1000, 5000])
        {
            *bucket += u64::from(elapsed <= Duration::from_millis(ms));
        }
    }
}
#[derive(Serialize)]
pub struct Metrics {
    started: String,
    pub journal_height: Option<u32>,
    pub notes: Option<u64>,
    pub table_bytes: Option<u64>,
    pub advanced_at: Option<u64>,
    pub withdrawals: u64,
    pub reorgs: u64,
    pub build: Timing,
    pub fetch: Timing,
    pub prepare: Timing,
    pub query: Timing,
    pub errors: u64,
    pub rejected: u64,
}
impl Default for Metrics {
    fn default() -> Self {
        Self {
            started: now().as_nanos().to_string(),
            journal_height: None,
            notes: None,
            table_bytes: None,
            advanced_at: None,
            withdrawals: 0,
            reorgs: 0,
            build: Timing::default(),
            fetch: Timing::default(),
            prepare: Timing::default(),
            query: Timing::default(),
            errors: 0,
            rejected: 0,
        }
    }
}
impl Metrics {
    pub fn advance(&mut self, notes: u64, bytes: u64) {
        self.advanced_at = Some(now().as_secs());
        self.notes = Some(notes);
        self.table_bytes = Some(bytes);
    }
    pub fn snapshot(
        &self,
        block: Option<crate::Subject>,
        blocked: Option<u32>,
        pool: crate::protocol::Pool,
    ) -> serde_json::Value {
        serde_json::json!({
            "sampled_at":now().as_secs(),
            "height":block.map(|b| b.0),
            "hash":block.map(|(_,mut hash)|{ hash.reverse(); hash.map(|b|format!("{b:02x}")).concat() }),
            "capacity_exceeded_at":blocked,
            "max_notes":crate::protocol::LAYOUT.max_notes(pool),
            "stats":self
        })
    }
}
