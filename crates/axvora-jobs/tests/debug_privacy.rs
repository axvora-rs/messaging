use axvora_jobs::{CronSchedule, Job, JobFailure, RecurringJob};

#[test]
fn debug_omits_payloads_and_handler_text() -> Result<(), Box<dyn std::error::Error>> {
    let mut job = Job::new("private-kind", "private-body");
    job.last_error = Some("private-error".into());
    job.progress_message = Some("private-progress".into());
    job.tracestate = Some("private-trace".into());
    job.unique_key = Some("private-key".into());
    let failure = JobFailure {
        job_id: job.id,
        kind: job.kind.clone(),
        tenant_id: Some("private-tenant".into()),
        attempts: 1,
        max_attempts: 2,
        error: "private-handler".into(),
        will_retry: true,
    };
    let recurring = RecurringJob::new(
        "private-kind",
        "private-body",
        CronSchedule::parse("0 * * * *")?,
    );
    for item in [&job as &dyn std::fmt::Debug, &failure, &recurring] {
        assert!(!format!("{item:?}").contains("private-"));
        assert!(!format!("{item:#?}").contains("private-"));
    }
    assert_eq!(serde_json::json!(job)["payload"], "private-body");
    Ok(())
}

#[tokio::test]
async fn queue_debug_omits_job_ids_and_keys() -> Result<(), Box<dyn std::error::Error>> {
    use axvora_jobs::{JobQueue, MemoryJobQueue};

    let queue = MemoryJobQueue::new();
    let mut job = Job::new("private-kind", "private-body");
    job.unique_key = Some("private-key".into());
    let id = job.id.to_string();
    queue.enqueue(job).await?;
    for text in [format!("{queue:?}"), format!("{queue:#?}")] {
        assert!(!text.contains("private-"));
        assert!(!text.contains(&id));
    }
    Ok(())
}
