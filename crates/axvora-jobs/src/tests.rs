use super::*;
use async_trait::async_trait;
use jiff::SignedDuration;
use jiff::Timestamp;
use std::time::Duration;

#[test]
fn jobs_protocol_version_is_public_and_current() {
    assert_eq!(super::JOBS_PROTOCOL_VERSION, 5);
}

#[tokio::test]
async fn memory_claim_rejects_unbounded_batch_limits() {
    let queue = MemoryJobQueue::new();
    assert!(matches!(
        queue.claim("worker", 0, Duration::from_secs(60)).await,
        Err(JobError::InvalidJobGroup("claim batch limit out of range"))
    ));
    assert!(matches!(
        queue
            .claim(
                "worker",
                MAX_CLAIM_BATCH.saturating_add(1),
                Duration::from_secs(60)
            )
            .await,
        Err(JobError::InvalidJobGroup("claim batch limit out of range"))
    ));
}

/// Informational timing for memory claim after fail-closed limit validation.
/// Run: `cargo test -p axvora-jobs timing_memory_claim -- --ignored --nocapture`
#[tokio::test]
#[ignore = "informational timing: run explicitly with --ignored --nocapture"]
async fn timing_memory_claim_batch() {
    use std::time::Instant;
    let queue = MemoryJobQueue::new();
    for i in 0..64 {
        queue
            .enqueue(Job::new("timing", serde_json::json!({ "i": i })))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    // warmup
    let _ = queue
        .claim("worker", 8, Duration::from_secs(30))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let iterations = 200usize;
    let started = Instant::now();
    for _ in 0..iterations {
        // re-enqueue finished jobs by creating fresh queue each batch would dominate;
        // measure claim on a filled queue by resetting via new queue periodically.
        let queue = MemoryJobQueue::new();
        for i in 0..32 {
            queue
                .enqueue(Job::new("timing", serde_json::json!({ "i": i })))
                .await
                .unwrap_or_else(|error| panic!("{error}"));
        }
        let _ = queue
            .claim("worker", 8, Duration::from_secs(30))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    let elapsed = started.elapsed();
    let per = elapsed / iterations as u32;
    eprintln!(
        "timing_memory_claim_batch: iterations={iterations} total={elapsed:?} per_iter={per:?}"
    );
}

#[test]
fn job_trace_context_is_validated_and_preserved() {
    let job = Job::new("trace", serde_json::json!({}))
        .with_trace_context(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            Some("vendor=opaque"),
        )
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        job.traceparent.as_deref(),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );
    assert_eq!(job.tracestate.as_deref(), Some("vendor=opaque"));
    assert!(matches!(
        Job::new("trace", serde_json::json!({})).with_trace_context("bad", Option::<String>::None),
        Err(JobError::InvalidTraceContext)
    ));
}

#[test]
fn retry_backoff_is_bounded() {
    let policy = RetryPolicy {
        base: SignedDuration::from_secs(1),
        max: SignedDuration::from_secs(8),
    };
    assert_eq!(policy.delay(0), SignedDuration::ZERO);
    assert_eq!(policy.delay(1), SignedDuration::from_secs(1));
    assert_eq!(policy.delay(3), SignedDuration::from_secs(4));
    assert_eq!(policy.delay(10), SignedDuration::from_secs(8));
}

#[test]
fn cron_schedule_advances() {
    let schedule = CronSchedule::parse("0 0 * * * *").unwrap_or_else(|error| panic!("{error}"));
    let start: Timestamp = "2026-01-01T00:30:00Z"
        .parse()
        .unwrap_or_else(|error| panic!("{error}"));
    let next = schedule
        .next_after(start)
        .unwrap_or_else(|| panic!("no next run"));
    assert_eq!(next.to_string(), "2026-01-01T01:00:00Z");
}

#[test]
fn cron_schedule_accepts_five_field_expressions() {
    let schedule = CronSchedule::parse("0 * * * *").unwrap_or_else(|error| panic!("{error}"));
    let start: Timestamp = "2026-01-01T00:30:00Z"
        .parse()
        .unwrap_or_else(|error| panic!("{error}"));
    let next = schedule
        .next_after(start)
        .unwrap_or_else(|| panic!("no next run"));
    assert_eq!(next.to_string(), "2026-01-01T01:00:00Z");
}

#[test]
fn cron_schedule_rejects_subminute_schedules() {
    assert!(matches!(
        CronSchedule::parse("*/5 * * * * *"),
        Err(JobError::InvalidSchedule(_))
    ));
}

#[tokio::test]
async fn higher_priority_jobs_claim_first() {
    let queue = MemoryJobQueue::new();
    queue
        .enqueue(Job::new("normal", serde_json::json!({})).with_priority(10))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .enqueue(Job::new("urgent", serde_json::json!({})).with_priority(255))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = queue
        .claim("worker", 2, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed[0].kind, "urgent");
    assert_eq!(claimed[0].priority, 255);
    assert_eq!(claimed[1].kind, "normal");
}

#[tokio::test]
async fn unique_jobs_reject_active_duplicates_and_allow_terminal_reuse() {
    let queue = MemoryJobQueue::new();
    let first = Job::new("send", serde_json::json!({})).with_unique_key("send-42");
    let duplicate = Job::new("send", serde_json::json!({"again": true})).with_unique_key("send-42");
    queue
        .enqueue(first)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        queue.enqueue(duplicate).await,
        Err(JobError::DuplicateUniqueJob)
    ));
    let claimed = queue
        .claim("worker", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .complete_claim(&claimed[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .enqueue(Job::new("send", serde_json::json!({"retry": true})).with_unique_key("send-42"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[tokio::test]
async fn tenant_unique_keys_are_isolated() {
    let queue = MemoryJobQueue::new();
    let acme = axvora_tenancy::TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = axvora_tenancy::TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    queue
        .enqueue_for_tenant(
            &acme,
            Job::new("send", serde_json::json!({})).with_unique_key("invoice-42"),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .enqueue_for_tenant(
            &globex,
            Job::new("send", serde_json::json!({})).with_unique_key("invoice-42"),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[tokio::test]
async fn tenant_priority_claiming_is_scoped() {
    let queue = MemoryJobQueue::new();
    let acme = axvora_tenancy::TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = axvora_tenancy::TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    queue
        .enqueue_for_tenant(
            &acme,
            Job::new("low", serde_json::json!({})).with_priority(1),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .enqueue_for_tenant(
            &globex,
            Job::new("tenant-b-high", serde_json::json!({})).with_priority(255),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .enqueue_for_tenant(
            &acme,
            Job::new("high", serde_json::json!({})).with_priority(200),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = queue
        .claim_for_tenant(&acme, "worker", 2, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 2);
    assert_eq!(claimed[0].kind, "high");
    assert_eq!(claimed[1].kind, "low");
}

#[test]
fn max_attempts_are_bounded() {
    let job = Job::new("x", serde_json::json!({})).with_max_attempts(u32::MAX);
    assert_eq!(job.max_attempts, 10_000);
    let zero = Job::new("x", serde_json::json!({})).with_max_attempts(0);
    assert_eq!(zero.max_attempts, 1);
}

#[tokio::test]
async fn claim_complete_and_retry_cycle() {
    let queue = MemoryJobQueue::new();
    let job = Job::new("send-receipt", serde_json::json!({"order": 7})).with_max_attempts(2);
    let id = job.id;
    queue
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(queue.complete(id).await, Err(JobError::NotRunning(actual)) if actual==id));
    let claimed = queue
        .claim("worker-1", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].state, JobState::Running);

    queue
        .fail(id, "smtp timeout")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let stored = queue.get(id).unwrap_or_else(|| panic!("missing job"));
    assert_eq!(stored.state, JobState::Pending);
    assert_eq!(stored.attempts, 1);
}

#[tokio::test]
async fn exhausted_jobs_fail_terminally() {
    let queue = MemoryJobQueue::new();
    let job = Job::new("flaky", serde_json::json!({})).with_max_attempts(1);
    let id = job.id;
    queue
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .claim("worker", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .fail(id, "boom")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let stored = queue.get(id).unwrap_or_else(|| panic!("missing job"));
    assert_eq!(stored.state, JobState::Failed);
    assert!(stored.state.is_terminal());
}

#[tokio::test]
async fn cancelled_jobs_cannot_be_cancelled_twice() {
    let queue = MemoryJobQueue::new();
    let job = Job::new("manual", serde_json::json!({}));
    let id = job.id;
    queue
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .cancel(id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(queue.cancel(id).await, Err(JobError::AlreadyFinished(actual)) if actual==id));
}

#[tokio::test]
async fn tenant_queue_isolates_reads_claims_and_mutations() {
    let queue = MemoryJobQueue::new();
    let acme = axvora_tenancy::TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = axvora_tenancy::TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let acme_job = Job::new("report", serde_json::json!({"tenant": "acme"}));
    let globex_job = Job::new("report", serde_json::json!({"tenant": "globex"}));
    let acme_id = acme_job.id;
    let globex_id = globex_job.id;
    queue
        .enqueue_for_tenant(&acme, acme_job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .enqueue_for_tenant(&globex, globex_job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(queue
            .enqueue_for_tenant(
                &globex,
                Job {
                    id: acme_id,
                    ..Job::new("spoofed", serde_json::json!({}))
                }
            )
            .await, Err(JobError::DuplicateJob(actual)) if actual==acme_id));
    assert!(matches!(
        queue
            .enqueue_for_tenant(
                &globex,
                Job {
                    tenant_id: Some(acme.clone()),
                    ..Job::new("mismatched", serde_json::json!({}))
                }
            )
            .await,
        Err(JobError::TenantMismatch)
    ));

    assert!(
        queue
            .get_for_tenant(&acme, globex_id)
            .await
            .unwrap_or_default()
            .is_none()
    );
    assert!(matches!(
        queue.complete_for_tenant(&acme, globex_id).await,
        Err(JobError::UnknownJob(_))
    ));
    assert!(matches!(
        queue
            .fail_for_tenant(&acme, globex_id, "forbidden".to_owned())
            .await,
        Err(JobError::UnknownJob(_))
    ));
    assert!(matches!(
        queue.progress_for_tenant(&acme, globex_id, 50, None).await,
        Err(JobError::UnknownJob(_))
    ));
    let claimed = queue
        .claim_for_tenant(&acme, "worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].tenant_id.as_ref(), Some(&acme));
    assert_eq!(claimed[0].id, acme_id);
    assert!(matches!(
        queue.cancel_for_tenant(&acme, globex_id).await,
        Err(JobError::UnknownJob(_))
    ));
    assert_eq!(
        queue
            .get_for_tenant(&globex, globex_id)
            .await
            .unwrap_or_default()
            .map(|job| job.state),
        Some(JobState::Pending)
    );
    queue
        .complete_for_tenant(&acme, acme_id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        queue
            .get_for_tenant(&acme, acme_id)
            .await
            .unwrap_or_default()
            .map(|job| job.state),
        Some(JobState::Succeeded)
    );
}

struct EchoHandler {
    fail: bool,
}

#[async_trait]
impl JobHandler for EchoHandler {
    async fn handle(&self, _job: &Job, progress: &dyn ProgressReporter) -> Result<(), String> {
        progress
            .report(50, Some("halfway"))
            .await
            .map_err(|error| error.to_string())?;
        if self.fail {
            Err("boom".to_owned())
        } else {
            Ok(())
        }
    }
}

#[tokio::test]
async fn worker_processes_success_failure_and_unknown_kinds() {
    let queue = MemoryJobQueue::new();
    let mut registry = HandlerRegistry::new();
    registry.register("ok", EchoHandler { fail: false });
    registry.register("bad", EchoHandler { fail: true });
    for kind in ["ok", "bad", "unregistered"] {
        queue
            .enqueue(Job::new(kind, serde_json::json!({})))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    let config = WorkerConfig {
        worker_id: "worker-test".to_owned(),
        concurrency: 10,
        lease: Duration::from_secs(60),
        poll_interval: Duration::from_millis(1),
        failure_observer: None,
        middleware: Vec::new(),
    };
    let stats = process_once(&queue, &registry, &config)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(stats.claimed, 3);
    assert_eq!(stats.succeeded, 1);
    assert_eq!(stats.retried, 1);
    assert_eq!(stats.failed, 1);
}

struct CancellationHandler {
    started: tokio::sync::Mutex<
        Option<tokio::sync::oneshot::Sender<tokio_util::sync::CancellationToken>>,
    >,
}

#[async_trait]
impl JobHandler for CancellationHandler {
    async fn handle(&self, _job: &Job, progress: &dyn ProgressReporter) -> Result<(), String> {
        let cancellation = progress.cancellation_token();
        if let Some(started) = self.started.lock().await.take() {
            let _ = started.send(cancellation.clone());
        }
        cancellation.cancelled().await;
        Ok(())
    }
}

#[tokio::test]
async fn cancelling_a_running_job_signals_handler_and_keeps_terminal_state() {
    let queue = std::sync::Arc::new(MemoryJobQueue::new());
    let job = Job::new("cancel-aware", serde_json::json!({}));
    let job_id = job.id;
    queue
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("enqueue job: {error}"));
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let mut registry = HandlerRegistry::new();
    registry.register(
        "cancel-aware",
        CancellationHandler {
            started: tokio::sync::Mutex::new(Some(started_tx)),
        },
    );
    let worker_queue = queue.clone();
    let worker = tokio::spawn(async move {
        process_once(worker_queue.as_ref(), &registry, &WorkerConfig::default()).await
    });
    let token = started_rx
        .await
        .unwrap_or_else(|_| panic!("handler started"));
    queue
        .cancel(job_id)
        .await
        .unwrap_or_else(|error| panic!("cancel job: {error}"));
    let stats = worker
        .await
        .unwrap_or_else(|_| panic!("worker completed"))
        .unwrap_or_else(|error| panic!("worker observes cancellation: {error}"));
    assert!(token.is_cancelled());
    assert_eq!(stats.cancelled, 1);
    assert_eq!(
        queue.get(job_id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
    assert!(
        matches!(queue.complete(job_id).await, Err(JobError::AlreadyFinished(actual)) if actual==job_id)
    );
    assert_eq!(
        queue.get(job_id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
    assert!(
        matches!(queue.fail(job_id, "late handler failure").await, Err(JobError::AlreadyFinished(actual)) if actual==job_id)
    );
    assert_eq!(
        queue.get(job_id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
}

#[tokio::test]
async fn worker_stops_on_shutdown_signal() {
    let queue = MemoryJobQueue::new();
    let registry = HandlerRegistry::new();
    let config = WorkerConfig {
        worker_id: "worker-test".to_owned(),
        poll_interval: Duration::from_millis(5),
        ..WorkerConfig::default()
    };
    let (sender, mut receiver) = tokio::sync::watch::channel(false);
    let worker =
        tokio::spawn(async move { run_worker(&queue, &registry, &config, &mut receiver).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    sender.send(true).unwrap_or_else(|error| panic!("{error}"));
    let stats = tokio::time::timeout(Duration::from_secs(1), worker)
        .await
        .unwrap_or_else(|_| panic!("worker did not drain within shutdown deadline"))
        .unwrap_or_else(|error| panic!("{error}"))
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(stats.claimed, 0);
}

#[tokio::test]
async fn stale_worker_cannot_finish_a_reclaimed_job() -> Result<(), JobError> {
    let queue = MemoryJobQueue::new();
    queue
        .enqueue(Job::new("lease", serde_json::json!({})))
        .await?;
    let first = queue
        .claim("one", 1, Duration::from_millis(1))
        .await?
        .remove(0);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let current = queue
        .claim("two", 1, Duration::from_secs(30))
        .await?
        .remove(0);
    assert!(
        matches!(queue.complete_claim(&first).await, Err(JobError::LeaseLost(found)) if found == first.id)
    );
    assert!(
        matches!(queue.complete(first.id).await, Err(JobError::LeaseLost(found)) if found == first.id)
    );
    queue.complete_claim(&current).await
}

#[derive(Clone, Default)]
struct RecordingObserver {
    failures: std::sync::Arc<std::sync::Mutex<Vec<JobFailure>>>,
}

#[async_trait]
impl JobFailureObserver for RecordingObserver {
    async fn on_failure(&self, failure: &JobFailure) {
        self.failures
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(failure.clone());
    }
}

struct FailingHandler(&'static str);

#[async_trait]
impl JobHandler for FailingHandler {
    async fn handle(&self, _job: &Job, _progress: &dyn ProgressReporter) -> Result<(), String> {
        Err(self.0.to_owned())
    }
}

fn recording_config(observer: RecordingObserver) -> WorkerConfig {
    WorkerConfig {
        failure_observer: Some(std::sync::Arc::new(observer)),
        ..WorkerConfig::default()
    }
}

#[tokio::test]
async fn worker_notifies_observer_with_retry_classification() {
    let recording = RecordingObserver::default();
    let queue = MemoryJobQueue::new();
    queue
        .enqueue(Job::new("flaky", serde_json::json!({})).with_max_attempts(3))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let mut registry = HandlerRegistry::new();
    registry.register("flaky", FailingHandler("boom"));
    let stats = process_once(&queue, &registry, &recording_config(recording.clone()))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(stats.retried, 1);
    let failures = recording
        .failures
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].kind, "flaky");
    assert_eq!(failures[0].error, "boom");
    assert_eq!(failures[0].attempts, 1);
    assert!(failures[0].will_retry);
}

#[tokio::test]
async fn worker_marks_exhausted_failure_as_terminal_for_observers() {
    let recording = RecordingObserver::default();
    let queue = MemoryJobQueue::new();
    queue
        .enqueue(Job::new("flaky", serde_json::json!({})).with_max_attempts(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let mut registry = HandlerRegistry::new();
    registry.register("flaky", FailingHandler("boom"));
    let stats = process_once(&queue, &registry, &recording_config(recording.clone()))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(stats.failed, 1);
    let failures = recording
        .failures
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(failures.len(), 1);
    assert!(!failures[0].will_retry);
}

#[tokio::test]
async fn worker_notifies_observer_for_unknown_handler_kind() {
    let recording = RecordingObserver::default();
    let queue = MemoryJobQueue::new();
    queue
        .enqueue(Job::new("ghost", serde_json::json!({})))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let registry = HandlerRegistry::new();
    let stats = process_once(&queue, &registry, &recording_config(recording.clone()))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(stats.failed, 1);
    let failures = recording
        .failures
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].kind, "ghost");
    assert!(failures[0].error.contains("no handler registered"));
}

#[tokio::test]
async fn throttled_observer_bounds_reports_per_kind_and_error() {
    let recording = RecordingObserver::default();
    let throttled =
        ThrottledFailureObserver::new(recording.clone(), 2, Duration::from_millis(60), 2);
    let failure = JobFailure {
        job_id: uuid::Uuid::new_v4(),
        kind: "flaky".to_owned(),
        tenant_id: None,
        attempts: 1,
        max_attempts: 5,
        error: "boom".to_owned(),
        will_retry: true,
    };
    for _ in 0..5 {
        throttled.on_failure(&failure).await;
    }
    assert_eq!(throttled.reported_count("flaky", "boom"), 2);
    assert_eq!(throttled.suppressed_count("flaky", "boom"), 3);
    assert_eq!(
        recording
            .failures
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len(),
        2
    );

    // A different error is a different throttle key.
    let other = JobFailure {
        error: "other".to_owned(),
        ..failure.clone()
    };
    throttled.on_failure(&other).await;
    assert_eq!(throttled.reported_count("flaky", "other"), 1);

    // The tracked-key set stays bounded when new keys arrive.
    for kind in ["k1", "k2", "k3"] {
        throttled
            .on_failure(&JobFailure {
                kind: kind.to_owned(),
                error: "x".to_owned(),
                ..failure.clone()
            })
            .await;
    }
    assert!(throttled.tracked_keys() <= 2);

    // After the window passes, reports are admitted again.
    tokio::time::sleep(Duration::from_millis(70)).await;
    throttled.on_failure(&failure).await;
    assert_eq!(throttled.reported_count("flaky", "boom"), 1);
    assert_eq!(throttled.suppressed_count("flaky", "boom"), 0);
}

#[tokio::test]
async fn memory_chain_claims_in_order_and_cancels_dependents_on_terminal_failure() {
    let queue = MemoryJobQueue::new();
    let first = Job::new("step-a", serde_json::json!({})).with_max_attempts(1);
    let second = Job::new("step-b", serde_json::json!({}));
    let third = Job::new("step-c", serde_json::json!({}));
    let (first_id, second_id, third_id) = (first.id, second.id, third.id);
    let batch = queue
        .enqueue_chain(vec![first, second, third])
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let claimed = queue
        .claim("worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, first_id);

    queue
        .fail_claim(&claimed[0], "boom")
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(
        queue.get(second_id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
    assert_eq!(
        queue.get(third_id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
    let status = queue
        .batch_status(batch)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .unwrap_or_else(|| panic!("batch must exist"));
    assert_eq!(status.failed, 1);
    assert_eq!(status.cancelled, 2);
    assert!(status.is_finished());
}

#[tokio::test]
async fn memory_batch_status_counts_states_and_rejects_empty_group() {
    let queue = MemoryJobQueue::new();
    assert!(matches!(
        queue.enqueue_batch(vec![]).await,
        Err(JobError::InvalidJobGroup(_))
    ));

    let batch = queue
        .enqueue_batch(vec![
            Job::new("a", serde_json::json!({})),
            Job::new("b", serde_json::json!({})),
            Job::new("c", serde_json::json!({})),
        ])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = queue
        .claim("worker", 2, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .complete_claim(&claimed[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let status = queue
        .batch_status(batch)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .unwrap_or_else(|| panic!("batch must exist"));
    assert_eq!(status.total(), 3);
    assert_eq!(status.succeeded, 1);
    assert_eq!(status.running, 1);
    assert_eq!(status.pending, 1);
    assert!(
        queue
            .batch_status(uuid::Uuid::new_v4())
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_none()
    );
}

#[tokio::test]
async fn memory_enqueue_rejects_invalid_dependency_links() {
    let queue = MemoryJobQueue::new();

    let mut self_dep = Job::new("self", serde_json::json!({}));
    self_dep.depends_on = Some(self_dep.id);
    assert!(matches!(
        queue.enqueue(self_dep).await,
        Err(JobError::InvalidJobGroup("job must not depend on itself"))
    ));

    let mut missing = Job::new("orphan", serde_json::json!({}));
    missing.depends_on = Some(uuid::Uuid::new_v4());
    assert!(matches!(
        queue.enqueue(missing).await,
        Err(JobError::InvalidJobGroup("dependency parent is unknown"))
    ));

    let acme = axvora_tenancy::TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let parent = Job::new("parent", serde_json::json!({}));
    let parent_id = parent.id;
    queue
        .enqueue_for_tenant(&acme, parent)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let mut cross_tenant = Job::new("child", serde_json::json!({}));
    cross_tenant.depends_on = Some(parent_id);
    assert!(matches!(
        queue.enqueue(cross_tenant).await,
        Err(JobError::InvalidJobGroup(
            "dependency parent belongs to a different tenant scope"
        ))
    ));
}

#[tokio::test]
async fn memory_failed_jobs_can_be_listed_and_replayed() {
    let queue = MemoryJobQueue::new();
    let job = Job::new("flaky", serde_json::json!({})).with_max_attempts(1);
    let id = job.id;
    queue
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = queue
        .claim("worker", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .fail_claim(&claimed[0], "boom")
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let failed = queue
        .failed_jobs(10)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].id, id);
    assert_eq!(failed[0].last_error.as_deref(), Some("boom"));

    assert!(
        queue
            .replay_failed(id)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
    );
    let replayed = queue.get(id).unwrap_or_else(|| panic!("job must exist"));
    assert_eq!(replayed.state, JobState::Pending);
    assert_eq!(replayed.attempts, 0);
    assert_eq!(replayed.last_error, None);
    assert!(
        !queue
            .replay_failed(id)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
    );
    assert!(matches!(
        queue.replay_failed(uuid::Uuid::new_v4()).await,
        Err(JobError::UnknownJob(_))
    ));
}

struct CountingHandler {
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl JobHandler for CountingHandler {
    async fn handle(&self, _job: &Job, _progress: &dyn ProgressReporter) -> Result<(), String> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum TraceMode {
    Pass,
}

struct TraceMiddleware {
    name: &'static str,
    mode: TraceMode,
    events: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

#[async_trait]
impl JobMiddleware for TraceMiddleware {
    async fn process(
        &self,
        job: &Job,
        progress: &dyn ProgressReporter,
        next: &NextJob<'_>,
    ) -> Result<(), String> {
        self.events
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .push(format!("{}:before", self.name));
        let result = match self.mode {
            TraceMode::Pass => next.run(job, progress).await,
        };
        self.events
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .push(format!("{}:after", self.name));
        result
    }
}

fn trace_middleware(
    name: &'static str,
    mode: TraceMode,
    events: &std::sync::Arc<std::sync::Mutex<Vec<String>>>,
) -> std::sync::Arc<dyn JobMiddleware> {
    std::sync::Arc::new(TraceMiddleware {
        name,
        mode,
        events: std::sync::Arc::clone(events),
    })
}

#[tokio::test]
async fn worker_middleware_wraps_handler_in_order() {
    let queue = MemoryJobQueue::new();
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut registry = HandlerRegistry::new();
    registry.register(
        "kind",
        CountingHandler {
            calls: std::sync::Arc::clone(&calls),
        },
    );
    queue
        .enqueue(Job::new("kind", serde_json::json!({})))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let config = WorkerConfig {
        middleware: vec![
            trace_middleware("outer", TraceMode::Pass, &events),
            trace_middleware("inner", TraceMode::Pass, &events),
        ],
        ..WorkerConfig::default()
    };
    let stats = process_once(&queue, &registry, &config)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(stats.succeeded, 1);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    let events = events.lock().unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        events.as_slice(),
        ["outer:before", "inner:before", "inner:after", "outer:after"]
    );
}

#[tokio::test]
async fn worker_middleware_can_short_circuit_and_fail() {
    let queue = MemoryJobQueue::new();
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut registry = HandlerRegistry::new();
    registry.register(
        "kind",
        CountingHandler {
            calls: std::sync::Arc::clone(&calls),
        },
    );
    let skipped = Job::new("kind", serde_json::json!({}));
    let denied = Job::new("kind", serde_json::json!({})).with_max_attempts(1);
    let (skipped_id, denied_id) = (skipped.id, denied.id);
    queue
        .enqueue(skipped)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .enqueue(denied)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let config = WorkerConfig {
        middleware: vec![std::sync::Arc::new(ConditionalMiddleware { events })],
        ..WorkerConfig::default()
    };
    let stats = process_once(&queue, &registry, &config)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(stats.claimed, 2);
    assert_eq!(stats.succeeded, 1);
    assert_eq!(stats.failed, 1);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(
        queue.get(denied_id).map(|job| job.state),
        Some(JobState::Failed)
    );
    assert_eq!(
        queue.get(denied_id).and_then(|job| job.last_error),
        Some("policy denied".to_owned())
    );
    assert_eq!(
        queue.get(skipped_id).map(|job| job.state),
        Some(JobState::Succeeded)
    );
}

struct ConditionalMiddleware {
    events: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

#[async_trait]
impl JobMiddleware for ConditionalMiddleware {
    async fn process(
        &self,
        job: &Job,
        progress: &dyn ProgressReporter,
        next: &NextJob<'_>,
    ) -> Result<(), String> {
        self.events
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .push(job.kind.clone());
        let _ = (progress, next);
        if job.max_attempts == 1 {
            Err("policy denied".to_owned())
        } else {
            // Short-circuit: never invoke the handler.
            Ok(())
        }
    }
}

#[tokio::test]
async fn live_claim_can_cancel_and_stale_claim_cannot() {
    let queue = MemoryJobQueue::new();
    let job = Job::new("cancellable", serde_json::json!({})).with_max_attempts(2);
    let id = job.id;
    queue
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let first = queue
        .claim("one", 1, Duration::from_millis(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .remove(0);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let current = queue
        .claim("two", 1, Duration::from_secs(30))
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .remove(0);
    assert!(
        matches!(queue.cancel_claim(&first).await, Err(JobError::LeaseLost(found)) if found == id),
        "a stale claim must not cancel the reclaimed job"
    );
    assert_eq!(queue.get(id).map(|job| job.state), Some(JobState::Running));
    queue
        .cancel_claim(&current)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let cancelled = queue.get(id).unwrap_or_else(|| panic!("missing job"));
    assert_eq!(cancelled.state, JobState::Cancelled);
    assert_eq!(cancelled.lease_until, None);
    assert!(
        matches!(queue.cancel_claim(&current).await, Err(JobError::AlreadyFinished(found)) if found == id),
        "a finished job reports AlreadyFinished, not a lease failure"
    );
}

#[tokio::test]
async fn expired_claim_cannot_cancel() {
    let queue = MemoryJobQueue::new();
    let job = Job::new("expiring", serde_json::json!({}));
    let id = job.id;
    queue
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = queue
        .claim("worker", 1, Duration::from_millis(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .remove(0);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        matches!(queue.cancel_claim(&claimed).await, Err(JobError::LeaseLost(found)) if found == id),
        "an expired lease must not cancel through the fenced path"
    );
    // The ID-based privileged path still cancels the expired lease.
    queue
        .cancel(id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        queue.get(id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
}

#[tokio::test]
async fn cancel_claim_cancels_blocked_dependents() {
    let queue = MemoryJobQueue::new();
    let first = Job::new("step-a", serde_json::json!({}));
    let second = Job::new("step-b", serde_json::json!({}));
    let third = Job::new("step-c", serde_json::json!({}));
    let (first_id, second_id, third_id) = (first.id, second.id, third.id);
    let batch = queue
        .enqueue_chain(vec![first, second, third])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = queue
        .claim("worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, first_id);
    queue
        .cancel_claim(&claimed[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        queue.get(first_id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
    assert_eq!(
        queue.get(second_id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
    assert_eq!(
        queue.get(third_id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
    let status = queue
        .batch_status(batch)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .unwrap_or_else(|| panic!("batch must exist"));
    assert_eq!(status.cancelled, 3);
}

#[tokio::test]
async fn tenant_cancel_claim_rejects_wrong_tenant_and_stale_claim() {
    let queue = MemoryJobQueue::new();
    let acme = axvora_tenancy::TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = axvora_tenancy::TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let job = Job::new("tenant-cancellable", serde_json::json!({})).with_max_attempts(2);
    let id = job.id;
    queue
        .enqueue_for_tenant(&acme, job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let first = queue
        .claim_for_tenant(&acme, "one", 1, Duration::from_millis(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .remove(0);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let current = queue
        .claim_for_tenant(&acme, "two", 1, Duration::from_secs(30))
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .remove(0);
    assert!(
        matches!(
            queue
                .cancel_claim_for_tenant(&globex, &current)
                .await,
            Err(JobError::UnknownJob(found)) if found == id
        ),
        "a claim presented under another tenant is unknown"
    );
    assert!(
        matches!(
            queue
                .cancel_claim_for_tenant(&acme, &first)
                .await,
            Err(JobError::LeaseLost(found)) if found == id
        ),
        "a stale tenant claim must not cancel the reclaimed job"
    );
    assert_eq!(
        queue
            .get_for_tenant(&acme, id)
            .await
            .unwrap_or_default()
            .map(|job| job.state),
        Some(JobState::Running)
    );
    queue
        .cancel_claim_for_tenant(&acme, &current)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        queue
            .get_for_tenant(&acme, id)
            .await
            .unwrap_or_default()
            .map(|job| job.state),
        Some(JobState::Cancelled)
    );
}

#[tokio::test]
async fn id_cancel_still_cancels_a_live_lease() {
    let queue = MemoryJobQueue::new();
    let job = Job::new("live-lease", serde_json::json!({}));
    let id = job.id;
    queue
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let _claimed = queue
        .claim("worker", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    queue
        .cancel(id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        queue.get(id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
}

#[tokio::test]
async fn forged_attempt_cannot_cancel_another_workers_claim() {
    let queue = MemoryJobQueue::new();
    let job = Job::new("live-lease", serde_json::json!({}));
    let id = job.id;
    queue
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = queue
        .claim("worker-1", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .remove(0);
    let mut forged = claimed.clone();
    forged.attempts = forged.attempts.saturating_add(1);
    assert!(
        matches!(queue.cancel_claim(&forged).await, Err(JobError::LeaseLost(found)) if found == id),
        "a claim with a different attempt number must not cancel"
    );
    assert_eq!(queue.get(id).map(|job| job.state), Some(JobState::Running));
    queue
        .cancel_claim(&claimed)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        queue.get(id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
}

#[tokio::test]
async fn cancel_claim_reports_unknown_and_non_running_claims() {
    let queue = MemoryJobQueue::new();
    let mut missing = Job::new("missing", serde_json::json!({}));
    missing.state = JobState::Running;
    missing.attempts = 1;
    missing.lease_until = Some(
        Timestamp::now()
            .saturating_add(SignedDuration::from_secs(60))
            .unwrap_or(Timestamp::MAX),
    );
    assert!(
        matches!(queue.cancel_claim(&missing).await, Err(JobError::UnknownJob(found)) if found == missing.id)
    );
    let pending = Job::new("pending", serde_json::json!({}));
    queue
        .enqueue(pending.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        matches!(queue.cancel_claim(&pending).await, Err(JobError::NotRunning(found)) if found == pending.id)
    );
}

#[tokio::test]
async fn concurrent_cancel_claim_only_the_live_lease_wins() {
    // Two workers hold successive leases on the same job. Both race to
    // cancel through the fenced path; exactly one (the live lease) may
    // succeed, and the other must observe LeaseLost.
    let queue = std::sync::Arc::new(MemoryJobQueue::new());
    let job = Job::new("raced", serde_json::json!({})).with_max_attempts(3);
    let id = job.id;
    queue
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let first = queue
        .claim("one", 1, Duration::from_millis(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .remove(0);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let current = queue
        .claim("two", 1, Duration::from_secs(30))
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .remove(0);
    let stale_queue = std::sync::Arc::clone(&queue);
    let stale = tokio::spawn(async move { stale_queue.cancel_claim(&first).await });
    let live_queue = std::sync::Arc::clone(&queue);
    let live = tokio::spawn(async move { live_queue.cancel_claim(&current).await });
    let (stale_result, live_result) = tokio::join!(stale, live);
    let stale_result = stale_result.unwrap_or_else(|error| panic!("{error}"));
    let live_result = live_result.unwrap_or_else(|error| panic!("{error}"));
    assert!(
        matches!(stale_result, Err(JobError::LeaseLost(found)) if found == id),
        "stale claim must lose the race"
    );
    live_result.unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        queue.get(id).map(|job| job.state),
        Some(JobState::Cancelled)
    );
}
