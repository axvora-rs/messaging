#![cfg(feature = "redis")]

use std::collections::BTreeMap;
use uuid::Uuid;

use axvora_messaging::{InboundMessage, PublishContext, Publisher, redis_streams::RedisStreams};

fn redis_test_url() -> String {
    std::env::var("AXVORA_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned())
}

#[tokio::test]
#[ignore = "requires real Redis server"]
async fn redis_streams_live_publish_consume_ack_dlq_and_replay()
-> Result<(), Box<dyn std::error::Error>> {
    let url = redis_test_url();
    let streams = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        RedisStreams::connect(&url),
    )
    .await??;

    let suffix = Uuid::new_v4().to_string();
    let topic = format!("test.topic.{suffix}");
    let group = format!("test_group_{suffix}");
    let consumer = "test_consumer_1";

    // 1. Ensure consumer group (MKSTREAM)
    streams.ensure_group(&topic, &group).await?;

    // 2. Publish message using Publisher trait
    let message_id = Uuid::new_v4();
    let context = PublishContext {
        message_id,
        topic: topic.clone(),
        tenant: Some("tenant-live-1".to_owned()),
        headers: BTreeMap::from([("trace_id".to_owned(), "trace-xyz".to_owned())]),
        attempt: 1,
    };
    let payload = serde_json::json!({"action": "create_order", "amount": 100});
    streams.publish(&context, &payload).await?;

    // 3. Read new entry via consumer group
    let messages = streams.read_new(&topic, &group, consumer, 10).await?;
    assert_eq!(messages.len(), 1, "expected 1 message in stream");
    let (entry_id, inbound) = &messages[0];
    assert_eq!(inbound.id, message_id);
    assert_eq!(inbound.topic, topic);
    assert_eq!(inbound.tenant.as_deref(), Some("tenant-live-1"));
    assert_eq!(inbound.payload["amount"], 100);

    // 4. Acknowledge entry
    streams.ack(&topic, &group, entry_id).await?;

    // 5. Append another message directly and move it to dead-letter
    let poison_id = Uuid::new_v4();
    let poison_message = InboundMessage {
        id: poison_id,
        topic: topic.clone(),
        payload: serde_json::json!({"corrupt": true}),
        tenant: Some("tenant-live-1".to_owned()),
        headers: BTreeMap::new(),
    };
    let poison_entry = streams.append(&topic, &poison_message).await?;
    let poison_read = streams.read_new(&topic, &group, consumer, 10).await?;
    assert_eq!(poison_read.len(), 1);

    streams
        .dead_letter(
            &topic,
            &group,
            &poison_entry,
            &poison_message,
            "simulated poison handler error",
        )
        .await?;

    // 6. Replay dead letters back to origin stream
    let replayed_count = streams.replay_dead_letters(&topic, 10).await?;
    assert_eq!(replayed_count, 1, "expected 1 replayed dead letter");

    // 7. Verify the replayed message can be consumed from the group
    let replayed_messages = streams.read_new(&topic, &group, consumer, 10).await?;
    assert_eq!(
        replayed_messages.len(),
        1,
        "expected 1 replayed message in stream"
    );
    let (replayed_entry_id, replayed_inbound) = &replayed_messages[0];
    assert_eq!(replayed_inbound.id, poison_id);
    streams.ack(&topic, &group, replayed_entry_id).await?;

    Ok(())
}
