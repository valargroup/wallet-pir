//! Complete sequential publication passes with product-owned pacing.
//!
//! The consumer engine owns phase ordering; this module only schedules complete
//! non-overlapping passes and never grants serving authority.

use std::{
    future::Future,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// One complete product operation, including its final authority checks.
/// Observation callbacks describe progress only and must not change authority.
pub trait SyncTask: Send {
    type Report: Send;
    type Error: Send;

    fn synchronize(&mut self) -> impl Future<Output = Result<Self::Report, Self::Error>> + Send;
    fn started(&mut self) {}
    fn finished(
        &mut self,
        _result: &Result<Self::Report, Self::Error>,
        _completed: SystemTime,
        _elapsed: Duration,
    ) {
    }
    /// Continuous-loop logging; one-shot callers retain their existing logging.
    fn report(&self, _result: &Result<Self::Report, Self::Error>) {}
    /// Whether `error` must stop continuous synchronization instead of being
    /// retried. By default every failure is retried.
    fn terminal(&self, _error: &Self::Error) -> bool {
        false
    }
    /// Whether `error` is expected to clear within seconds, such as a publisher
    /// that is restarting. The next pass then starts after [`TRANSIENT_RETRY`]
    /// instead of the failure backoff, for up to [`TRANSIENT_ATTEMPTS`] failures
    /// in a row. Those retries do not lengthen the backoff that follows.
    fn transient(&self, _error: &Self::Error) -> bool {
        false
    }
    /// Wait between publication passes. Products may maintain peer promises
    /// during this wait; the next publication pass still starts only at the deadline.
    fn wait_until(&mut self, deadline: tokio::time::Instant) -> impl Future<Output = ()> + Send {
        tokio::time::sleep_until(deadline)
    }
}

/// Retry delay after a [`SyncTask::transient`] failure.
pub const TRANSIENT_RETRY: Duration = Duration::from_secs(1);
/// Consecutive failures retried after [`TRANSIENT_RETRY`] before the ordinary
/// backoff applies, so an outage longer than a restart stops fast polling. A
/// publisher stop, start and first publication fit well inside it.
pub const TRANSIENT_ATTEMPTS: u32 = 90;

/// Owns one adapter and runs complete, non-overlapping synchronization passes.
/// Dropping the outer future retains the product's existing cancellation rules;
/// this manager never races a pass against a timer or retries part of a pass.
pub struct SyncManager<T> {
    task: T,
    success_interval: Option<Duration>,
}
impl<T> SyncManager<T> {
    pub fn new(task: T) -> Self {
        Self {
            task,
            success_interval: None,
        }
    }
    /// Use a product's freshness budget for successful passes. Failure backoff
    /// and the default cadence remain unchanged.
    pub fn with_success_interval(mut self, interval: Duration) -> Self {
        assert!(
            !interval.is_zero(),
            "successful polling interval must be positive"
        );
        self.success_interval = Some(interval);
        self
    }
    pub fn task(&self) -> &T {
        &self.task
    }
    pub fn task_mut(&mut self) -> &mut T {
        &mut self.task
    }
}
impl<T: SyncTask> SyncManager<T> {
    pub async fn poll_once(&mut self) -> Result<T::Report, T::Error> {
        let started = tokio::time::Instant::now();
        self.task.started();
        let result = self.task.synchronize().await;
        self.task
            .finished(&result, SystemTime::now(), started.elapsed());
        result
    }
    /// Poll until a pass fails with an error the task marks terminal, and
    /// return that error unchanged. Every other failure is retried with backoff.
    pub async fn run(self) -> T::Error {
        match self.run_until(std::future::pending()).await {
            Some(error) => error,
            None => unreachable!("a pending stop never completes"),
        }
    }
    /// [`Self::run`] until `stop` completes, then `None`. `stop` ends only the
    /// wait between passes: a pass already started finishes, with its final
    /// authority checks and durable writes, before this returns.
    pub async fn run_until(mut self, stop: impl Future<Output = ()>) -> Option<T::Error> {
        tokio::pin!(stop);
        let mut failures = 0u32;
        let mut restarting = 0u32;
        loop {
            tokio::select! {
                biased;
                _ = &mut stop => return None,
                _ = std::future::ready(()) => {}
            }
            let result = self.poll_once().await;
            self.task.report(&result);
            let mut transient = false;
            match result {
                Ok(_) => (failures, restarting) = (0, 0),
                Err(error) if self.task.terminal(&error) => return Some(error),
                Err(error) if self.task.transient(&error) && restarting < TRANSIENT_ATTEMPTS => {
                    restarting += 1;
                    transient = true;
                }
                Err(_) => failures = failures.saturating_add(1),
            }
            let jitter = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| u64::from(d.subsec_nanos()) % 1000);
            let wait = if transient {
                TRANSIENT_RETRY
            } else {
                self.success_interval
                    .filter(|_| failures == 0)
                    .unwrap_or_else(|| delay(failures, jitter))
            };
            tokio::select! {
                biased;
                _ = &mut stop => return None,
                _ = self.task.wait_until(tokio::time::Instant::now() + wait) => {}
            }
        }
    }
}
/// Maintain peer promises while one owned phase runs. The operation is never
/// cancelled by a timer, and maintenance does not start another consumer pass.
///
/// The operation keeps running during maintenance: both may need the same lock,
/// and an operation paused while holding it, or next in line for it, would never
/// let maintenance finish. Maintenance that has started always finishes, also
/// when the operation ends first.
pub async fn maintain_during<T, F, M, MF>(operation: F, interval: Duration, mut maintain: M) -> T
where
    F: Future<Output = T>,
    M: FnMut() -> MF,
    MF: Future<Output = ()>,
{
    let mut timer = tokio::time::interval(interval);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer.tick().await;
    tokio::pin!(operation);
    loop {
        tokio::select! {
            result = &mut operation => return result,
            _ = timer.tick() => {}
        }
        let maintenance = maintain();
        tokio::pin!(maintenance);
        tokio::select! {
            result = &mut operation => {
                maintenance.await;
                return result;
            }
            _ = &mut maintenance => {}
        }
    }
}

fn delay(failures: u32, jitter_ms: u64) -> Duration {
    let seconds = 5u64.saturating_mul(1u64 << failures.min(5)).min(120);
    Duration::from_millis(seconds * 1000 + jitter_ms % 1000)
}

#[cfg(test)]
mod tests;
