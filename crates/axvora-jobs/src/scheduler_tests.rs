use super::{RecurringJob, Scheduler, occurrence_key, run_scheduler};
use crate::{CronSchedule, JobError, JobQueue, MemoryJobQueue, TenantJobQueue};
use axvora_tenancy::TenantId;
use jiff::Timestamp;
use std::time::Duration;

fn at(value: &str) -> Timestamp {
    value.parse().unwrap_or_else(|error| panic!("{error}"))
}

fn every_minute() -> CronSchedule {
    CronSchedule::parse("0 * * * * *").unwrap_or_else(|error| panic!("{error}"))
}

fn recurring(kind: &str) -> RecurringJob {
    RecurringJob::new(kind, serde_json::json!({}), every_minute())
}

#[tokio::test]
async fn tick_enqueues_once_per_due_occurrence() {
    let queue = MemoryJobQueue::new();
    let mut scheduler = Scheduler::new();
    scheduler.register(recurring("report"), at("2026-01-01T00:00:00Z"));

    let before_due = scheduler
        .tick(&queue, at("2026-01-01T00:00:30Z"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(before_due, 0);

    let due = scheduler
        .tick(&queue, at("2026-01-01T00:01:00Z"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(due, 1);

    let same_tick = scheduler
        .tick(&queue, at("2026-01-01T00:01:00Z"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(same_tick, 0);
    assert_eq!(queue.len(), 1);
}

#[tokio::test]
async fn tick_collapses_missed_occurrences_into_latest() {
    let queue = MemoryJobQueue::new();
    let mut scheduler = Scheduler::new();
    scheduler.register(recurring("report"), at("2026-01-01T00:00:00Z"));

    let enqueued = scheduler
        .tick(&queue, at("2026-01-01T00:10:00Z"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(enqueued, 1);
    let claimed = queue
        .claim("worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].scheduled_for, Some(at("2026-01-01T00:10:00Z")));
}

#[tokio::test]
async fn tenant_schedule_stamps_tenant_context() {
    let queue = MemoryJobQueue::new();
    let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let mut scheduler = Scheduler::new();
    scheduler.register(
        recurring("report").with_tenant(acme.clone()),
        at("2026-01-01T00:00:00Z"),
    );
    scheduler
        .tick(&queue, at("2026-01-01T00:01:00Z"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let claimed = queue
        .claim_for_tenant(&acme, "worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].tenant_id.as_ref(), Some(&acme));
    let foreign = queue
        .claim_for_tenant(&globex, "worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(foreign.is_empty());
}

#[tokio::test]
async fn overlapping_scheduler_instances_dedupe_occurrences() {
    let queue = MemoryJobQueue::new();
    let mut first = Scheduler::new();
    let mut second = Scheduler::new();
    first.register(recurring("report"), at("2026-01-01T00:00:00Z"));
    second.register(recurring("report"), at("2026-01-01T00:00:00Z"));
    let now = at("2026-01-01T00:01:00Z");

    assert_eq!(
        first
            .tick(&queue, now)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        1
    );
    assert_eq!(
        second
            .tick(&queue, now)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        0
    );
    assert_eq!(queue.len(), 1);
}

#[tokio::test]
async fn run_scheduler_stops_on_shutdown() {
    let queue = std::sync::Arc::new(MemoryJobQueue::new());
    // Minute-granularity cron: register two minutes in the past so the
    // first tick deterministically finds a due (collapsed) occurrence.
    let schedule = CronSchedule::parse("* * * * *").unwrap_or_else(|error| panic!("{error}"));
    let mut scheduler = Scheduler::new();
    scheduler.register(
        RecurringJob::new("pulse", serde_json::json!({}), schedule),
        Timestamp::now()
            .checked_sub(jiff::SignedDuration::from_secs(120))
            .unwrap_or(Timestamp::UNIX_EPOCH),
    );
    let (sender, mut receiver) = tokio::sync::watch::channel(false);
    let task_queue = std::sync::Arc::clone(&queue);
    let task = tokio::spawn(async move {
        run_scheduler(
            &*task_queue,
            &mut scheduler,
            Duration::from_millis(5),
            &mut receiver,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    sender.send(true).unwrap_or_else(|error| panic!("{error}"));
    let total = task
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(total, 1);
    assert_eq!(queue.len(), 1);
}

#[test]
fn occurrence_keys_are_deterministic_and_bounded() {
    let occurrence = at("2026-01-01T00:00:00Z");
    let long_kind = "k".repeat(500);
    let key = occurrence_key(&long_kind, occurrence);
    assert_eq!(key, occurrence_key(&long_kind, occurrence));
    assert!(key.len() <= 128);
    assert!(!key.contains(&long_kind));
    assert_ne!(
        occurrence_key("a", occurrence),
        occurrence_key("a", at("2026-01-01T00:01:00Z"))
    );
    let error: Result<(), JobError> = Err(JobError::InvalidSchedule("x".to_owned()));
    assert!(error.is_err());
}
