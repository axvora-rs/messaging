use axvora_messaging::{DeadLetter, InboundMessage, OutboxMessage, PublishContext};

#[test]
fn debug_omits_headers_payload_and_failure_text() {
    let mut out = OutboxMessage::new("private-topic", "private-body");
    out.headers
        .insert("private-header".into(), "private-value".into());
    out.last_error = Some("private-error".into());
    out.tenant = Some("private-tenant".into());
    let context = PublishContext::from(&out);
    let mut incoming = InboundMessage::new(&out.topic, out.payload.clone());
    incoming.headers = out.headers.clone();
    let dead = DeadLetter {
        message: out.clone(),
        failure: "private-failure".into(),
        dead_at: out.created_at,
    };
    for item in [&out as &dyn std::fmt::Debug, &context, &incoming, &dead] {
        assert!(!format!("{item:?}").contains("private-"));
        assert!(!format!("{item:#?}").contains("private-"));
    }
    assert_eq!(
        serde_json::json!(dead)["message"]["payload"],
        "private-body"
    );
    assert_eq!(
        serde_json::json!(incoming)["headers"]["private-header"],
        "private-value"
    );
}

#[tokio::test]
async fn queue_debug_omits_routing_keys_and_ids() -> Result<(), Box<dyn std::error::Error>> {
    use axvora_messaging::{
        DeadLetterQueue, Inbox, MemoryDeadLetterQueue, MemoryInbox, MemoryOutbox, Outbox,
    };

    let inbox = MemoryInbox::new();
    let outbox = MemoryOutbox::new();
    let dead = MemoryDeadLetterQueue::new();
    let message = OutboxMessage::new("private-topic", "private-body");
    let id = message.id.to_string();
    assert!(inbox.record(message.id, &message.topic).await?);
    dead.bury(&message, "private-failure").await?;
    outbox.enqueue(message).await?;
    for item in [&inbox as &dyn std::fmt::Debug, &outbox, &dead] {
        for text in [format!("{item:?}"), format!("{item:#?}")] {
            assert!(!text.contains("private-"));
            assert!(!text.contains(&id));
        }
    }
    Ok(())
}
