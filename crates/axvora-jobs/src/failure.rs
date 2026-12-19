//! Failure observation for worker runs.
//!
//! adapted from Laravel's job failure events and exception throttling: a
//! failing job is recorded by the queue first, then observers are notified.
//! Notification loops are throttled per (kind, error) key in a fixed window
//! so a persistently failing job cannot flood alerting/log pipelines.

use std::{
    collections::BTreeMap,
    sync::Mutex,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use uuid::Uuid;

/// Snapshot of one recorded job failure, handed to observers after the
/// queue has persisted the failure and decided on retry.
#[derive(Clone)]
pub struct JobFailure {
    pub job_id: Uuid,
    pub kind: String,
    /// Owning tenant, or `None` for platform-wide jobs.
    pub tenant_id: Option<String>,
    /// Attempts used when this failure was recorded (claim already counted).
    pub attempts: u32,
    pub max_attempts: u32,
    /// Handler error text exactly as recorded by the queue. Observers are
    /// application code; they must not forward this to untrusted sinks.
    pub error: String,
    /// Whether the queue scheduled another attempt for this job.
    pub will_retry: bool,
}

/// Receives recorded job failures. Implementations must be cheap and must
/// never panic: the worker awaits them inline after recording the failure.
#[async_trait]
pub trait JobFailureObserver: Send + Sync {
    async fn on_failure(&self, failure: &JobFailure);
}

#[derive(Clone, Debug)]
struct WindowState {
    window_started: Instant,
    reported: usize,
    suppressed: usize,
}

/// Journals inner observers per (kind, error) key in a fixed window.
///
/// Port of Laravel's `RateLimiter`-based exception throttling for job
/// failures: at most `max_reports` notifications per key per `window`;
/// further failures inside the window are counted as suppressed instead of
/// forwarded. The limiter is in-memory and per-process; a shared limiter
/// needs a distributed backing implementation by the application.
pub struct ThrottledFailureObserver<O> {
    inner: O,
    max_reports: usize,
    window: Duration,
    max_keys: usize,
    state: Mutex<BTreeMap<(String, String), WindowState>>,
}

impl<O> ThrottledFailureObserver<O> {
    /// Creates a throttling observer. `max_keys` bounds tracked keys;
    /// expired windows are pruned first, then the oldest window is evicted.
    pub fn new(inner: O, max_reports: usize, window: Duration, max_keys: usize) -> Self {
        Self {
            inner,
            max_reports: max_reports.max(1),
            window: window.max(Duration::from_millis(1)),
            max_keys: max_keys.max(1),
            state: Mutex::new(BTreeMap::new()),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, BTreeMap<(String, String), WindowState>> {
        // A poisoned limiter must not take the worker down with it; the
        // counters are diagnostics, not authoritative state.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Reports forwarded for this key in the current window.
    pub fn reported_count(&self, kind: &str, error: &str) -> usize {
        self.lock_state()
            .get(&(kind.to_owned(), error.to_owned()))
            .filter(|window| window.window_started.elapsed() < self.window)
            .map_or(0, |window| window.reported)
    }

    /// Reports suppressed for this key in the current window.
    pub fn suppressed_count(&self, kind: &str, error: &str) -> usize {
        self.lock_state()
            .get(&(kind.to_owned(), error.to_owned()))
            .filter(|window| window.window_started.elapsed() < self.window)
            .map_or(0, |window| window.suppressed)
    }

    /// Number of keys currently tracked (bounded by the configured cap).
    pub fn tracked_keys(&self) -> usize {
        self.lock_state().len()
    }

    fn admit(&self, key: &(String, String)) -> bool {
        let now = Instant::now();
        let mut state = self.lock_state();
        if let Some(entry) = state.get_mut(key) {
            if now.duration_since(entry.window_started) >= self.window {
                *entry = WindowState {
                    window_started: now,
                    reported: 0,
                    suppressed: 0,
                };
            }
            if entry.reported < self.max_reports {
                entry.reported += 1;
                return true;
            }
            entry.suppressed += 1;
            return false;
        }
        if state.len() >= self.max_keys {
            self.prune_expired(&mut state, now);
        }
        if state.len() >= self.max_keys {
            // Evict the oldest window to keep the map bounded. Repeated
            // failures for the evicted key simply start a fresh window.
            if let Some(oldest) = state
                .iter()
                .min_by_key(|(_, window)| window.window_started)
                .map(|(key, _)| key.clone())
            {
                state.remove(&oldest);
            }
        }
        state.insert(
            key.clone(),
            WindowState {
                window_started: now,
                reported: 1,
                suppressed: 0,
            },
        );
        true
    }

    fn prune_expired(&self, state: &mut BTreeMap<(String, String), WindowState>, now: Instant) {
        state.retain(|_, window| now.duration_since(window.window_started) < self.window);
    }
}

#[async_trait]
impl<O: JobFailureObserver> JobFailureObserver for ThrottledFailureObserver<O> {
    async fn on_failure(&self, failure: &JobFailure) {
        let key = (failure.kind.clone(), failure.error.clone());
        if self.admit(&key) {
            self.inner.on_failure(failure).await;
        }
    }
}

#[async_trait]
impl JobFailureObserver for std::sync::Arc<dyn JobFailureObserver> {
    async fn on_failure(&self, failure: &JobFailure) {
        (**self).on_failure(failure).await;
    }
}
