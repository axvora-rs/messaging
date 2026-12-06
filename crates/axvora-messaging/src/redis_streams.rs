//! Redis/Valkey Streams transport.
//!
//! Streams provide durable, consumer-group delivery with pending-entry
//! recovery. This adapter maps one AXVORA message to one stream entry:
//!
//! - producers `XADD` to the topic stream;
//! - consumers read with `XREADGROUP`, process, then `XACK`;
//! - entries abandoned by a crashed consumer are reclaimed with `XAUTOCLAIM`
//!   after a minimum idle time;
//! - poison messages are moved to `<topic>.dlq` and can be replayed.
//!
//! No Redis server is required at compile time. Runtime behavior needs a real
//! server; the encoding helpers are unit-tested without one.

use std::collections::BTreeMap;

use async_trait::async_trait;
use redis::{
    AsyncCommands,
    aio::ConnectionManager,
    streams::{
        StreamAutoClaimOptions, StreamAutoClaimReply, StreamId, StreamRangeReply,
        StreamReadOptions, StreamReadReply,
    },
};
use uuid::Uuid;

use crate::{InboundMessage, MessagingError, PublishContext, Publisher};

/// Default suffix for dead-letter streams.
pub const DEAD_LETTER_SUFFIX: &str = ".dlq";

/// Joins a topic and a dead-letter suffix.
pub fn dead_letter_stream_name(topic: &str, suffix: &str) -> String {
    format!("{topic}{suffix}")
}

/// Redis Streams client shared by producers and consumers.
#[derive(Clone)]
pub struct RedisStreams {
    connection: ConnectionManager,
    dead_letter_suffix: String,
}

impl std::fmt::Debug for RedisStreams {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RedisStreams")
            .field("dead_letter_suffix", &self.dead_letter_suffix)
            .finish_non_exhaustive()
    }
}

impl RedisStreams {
    /// Connects to `redis://` or `rediss://` and keeps the connection alive.
    pub async fn connect(url: &str) -> Result<Self, MessagingError> {
        let client = redis::Client::open(url)
            .map_err(|_| MessagingError::Storage("invalid Redis URL".to_owned()))?;
        let connection = client
            .get_connection_manager()
            .await
            .map_err(|_| MessagingError::Storage("Redis connection failed".to_owned()))?;
        Ok(Self {
            connection,
            dead_letter_suffix: DEAD_LETTER_SUFFIX.to_owned(),
        })
    }

    pub fn dead_letter_stream(&self, topic: &str) -> String {
        dead_letter_stream_name(topic, &self.dead_letter_suffix)
    }

    /// Creates the consumer group if it does not exist (`MKSTREAM` included).
    pub async fn ensure_group(&self, stream: &str, group: &str) -> Result<(), MessagingError> {
        let mut connection = self.connection.clone();
        match connection.xgroup_create_mkstream(stream, group, "$").await {
            Ok(()) => Ok(()),
            Err(error) if error.code() == Some("BUSYGROUP") => Ok(()),
            Err(_) => Err(MessagingError::Storage(
                "Redis consumer group creation failed".to_owned(),
            )),
        }
    }

    /// Appends one message and returns the stream entry id.
    pub async fn append(
        &self,
        stream: &str,
        message: &InboundMessage,
    ) -> Result<String, MessagingError> {
        let fields = encode_fields(message)?;
        let mut connection = self.connection.clone();
        connection
            .xadd_map::<_, _, _, String>(stream, "*", &fields)
            .await
            .map_err(|_| MessagingError::Storage("Redis XADD failed".to_owned()))
    }

    /// Reads new (never delivered) entries for a consumer.
    pub async fn read_new(
        &self,
        stream: &str,
        group: &str,
        consumer: &str,
        count: usize,
    ) -> Result<Vec<(String, InboundMessage)>, MessagingError> {
        let options = StreamReadOptions::default()
            .group(group, consumer)
            .count(count.clamp(1, 1_000));
        let mut connection = self.connection.clone();
        let reply: StreamReadReply = connection
            .xread_options(&[stream], &[">"], &options)
            .await
            .map_err(|_| MessagingError::Storage("Redis XREADGROUP failed".to_owned()))?;
        decode_reply(reply)
    }

    /// Acknowledges a processed entry.
    pub async fn ack(
        &self,
        stream: &str,
        group: &str,
        entry_id: &str,
    ) -> Result<(), MessagingError> {
        let mut connection = self.connection.clone();
        let _: u64 = connection
            .xack(stream, group, &[entry_id])
            .await
            .map_err(|_| MessagingError::Storage("Redis XACK failed".to_owned()))?;
        Ok(())
    }

    /// Reclaims pending entries idle for at least `min_idle_millis`.
    pub async fn reclaim(
        &self,
        stream: &str,
        group: &str,
        consumer: &str,
        min_idle_millis: u64,
        count: usize,
    ) -> Result<Vec<(String, InboundMessage)>, MessagingError> {
        let mut connection = self.connection.clone();
        let reply: StreamAutoClaimReply = connection
            .xautoclaim_options(
                stream,
                group,
                consumer,
                min_idle_millis,
                "0-0",
                StreamAutoClaimOptions::default().count(count.clamp(1, 1_000)),
            )
            .await
            .map_err(|_| MessagingError::Storage("Redis XAUTOCLAIM failed".to_owned()))?;
        reply
            .claimed
            .iter()
            .map(|entry| Ok((entry.id.clone(), decode_entry(entry)?)))
            .collect()
    }

    /// Moves a poison message to the dead-letter stream and acknowledges it.
    pub async fn dead_letter(
        &self,
        stream: &str,
        group: &str,
        entry_id: &str,
        message: &InboundMessage,
        failure: &str,
    ) -> Result<(), MessagingError> {
        let mut fields = encode_fields(message)?;
        fields.insert("failure".to_owned(), failure.to_owned());
        fields.insert("origin_stream".to_owned(), stream.to_owned());
        fields.insert("origin_entry".to_owned(), entry_id.to_owned());
        let dead_letter = self.dead_letter_stream(&message.topic);
        let mut connection = self.connection.clone();
        connection
            .xadd_map::<_, _, _, String>(&dead_letter, "*", &fields)
            .await
            .map_err(|_| MessagingError::Storage("Redis dead-letter XADD failed".to_owned()))?;
        self.ack(stream, group, entry_id).await
    }

    /// Replays up to `limit` dead letters back into their origin streams and
    /// deletes the replayed dead-letter entries.
    pub async fn replay_dead_letters(
        &self,
        topic: &str,
        limit: usize,
    ) -> Result<usize, MessagingError> {
        let dead_letter = self.dead_letter_stream(topic);
        let mut connection = self.connection.clone();
        let entries: StreamRangeReply = connection
            .xrange_count(&dead_letter, "-", "+", limit.clamp(1, 1_000))
            .await
            .map_err(|_| MessagingError::Storage("Redis dead-letter read failed".to_owned()))?;
        let mut replayed = 0;
        for entry in entries.ids {
            let message = decode_entry(&entry)?;
            let origin: Option<String> = entry.get("origin_stream");
            let stream = origin.unwrap_or_else(|| message.topic.clone());
            self.append(&stream, &message).await?;
            let _: u64 = connection
                .xdel(&dead_letter, &[entry.id.as_str()])
                .await
                .map_err(|_| {
                    MessagingError::Storage("Redis dead-letter delete failed".to_owned())
                })?;
            replayed += 1;
        }
        Ok(replayed)
    }
}

#[async_trait]
impl Publisher for RedisStreams {
    async fn publish(
        &self,
        context: &PublishContext,
        payload: &serde_json::Value,
    ) -> Result<(), MessagingError> {
        let message = InboundMessage {
            id: context.message_id,
            topic: context.topic.clone(),
            payload: payload.clone(),
            tenant: context.tenant.clone(),
            headers: context.headers.clone(),
        };
        self.append(&context.topic, &message).await.map(|_| ())
    }

    async fn ack(&self, _message_id: Uuid) -> Result<(), MessagingError> {
        // XADD is already durable; the consumer group acknowledges deliveries.
        Ok(())
    }
}

/// Encodes a message into stream fields.
pub fn encode_fields(message: &InboundMessage) -> Result<BTreeMap<String, String>, MessagingError> {
    let mut fields = BTreeMap::new();
    fields.insert("message_id".to_owned(), message.id.to_string());
    fields.insert("topic".to_owned(), message.topic.clone());
    fields.insert(
        "payload".to_owned(),
        serde_json::to_string(&message.payload)
            .map_err(|_| MessagingError::Storage("encode message payload".to_owned()))?,
    );
    if let Some(tenant) = &message.tenant {
        fields.insert("tenant".to_owned(), tenant.clone());
    }
    if !message.headers.is_empty() {
        fields.insert(
            "headers".to_owned(),
            serde_json::to_string(&message.headers)
                .map_err(|_| MessagingError::Storage("encode message headers".to_owned()))?,
        );
    }
    Ok(fields)
}

/// Decodes one stream entry into a message.
pub fn decode_entry(entry: &StreamId) -> Result<InboundMessage, MessagingError> {
    let id: String = entry
        .get("message_id")
        .ok_or_else(|| MessagingError::Storage("stream entry has no message_id".to_owned()))?;
    let topic: String = entry
        .get("topic")
        .ok_or_else(|| MessagingError::Storage("stream entry has no topic".to_owned()))?;
    let payload: String = entry
        .get("payload")
        .ok_or_else(|| MessagingError::Storage("stream entry has no payload".to_owned()))?;
    let tenant: Option<String> = entry.get("tenant");
    let headers: Option<String> = entry.get("headers");
    Ok(InboundMessage {
        id: Uuid::parse_str(&id)
            .map_err(|_| MessagingError::Storage("stream entry id is invalid".to_owned()))?,
        topic,
        payload: serde_json::from_str(&payload)
            .map_err(|_| MessagingError::Storage("stream payload is invalid".to_owned()))?,
        tenant,
        headers: headers
            .map(|headers| {
                serde_json::from_str(&headers)
                    .map_err(|_| MessagingError::Storage("stream headers are invalid".to_owned()))
            })
            .unwrap_or_else(|| Ok(BTreeMap::new()))?,
    })
}

fn decode_reply(reply: StreamReadReply) -> Result<Vec<(String, InboundMessage)>, MessagingError> {
    let mut messages = Vec::new();
    for key in reply.keys {
        for entry in key.ids {
            messages.push((entry.id.clone(), decode_entry(&entry)?));
        }
    }
    Ok(messages)
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::Value;
    use std::collections::HashMap;

    fn entry(fields: BTreeMap<String, String>) -> StreamId {
        StreamId {
            id: "1-0".to_owned(),
            map: fields
                .into_iter()
                .map(|(key, value)| (key, Value::BulkString(value.into_bytes())))
                .collect::<HashMap<_, _>>(),
        }
    }

    #[test]
    fn message_round_trips_through_stream_fields() {
        let message = InboundMessage {
            id: Uuid::new_v4(),
            topic: "orders.created".to_owned(),
            payload: serde_json::json!({"id": 7}),
            tenant: Some("acme".to_owned()),
            headers: BTreeMap::from([("trace".to_owned(), "abc".to_owned())]),
        };
        let fields = encode_fields(&message).unwrap_or_else(|error| panic!("{error}"));
        let decoded = decode_entry(&entry(fields)).unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(decoded, message);
    }

    #[test]
    fn optional_fields_may_be_absent() {
        let message = InboundMessage {
            id: Uuid::new_v4(),
            topic: "orders.created".to_owned(),
            payload: serde_json::json!({}),
            tenant: None,
            headers: BTreeMap::new(),
        };
        let fields = encode_fields(&message).unwrap_or_else(|error| panic!("{error}"));
        assert!(!fields.contains_key("tenant"));
        assert!(!fields.contains_key("headers"));
        let decoded = decode_entry(&entry(fields)).unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(decoded, message);
    }

    #[test]
    fn invalid_entries_are_rejected() {
        let mut fields = BTreeMap::new();
        fields.insert("topic".to_owned(), "orders.created".to_owned());
        fields.insert("payload".to_owned(), "{}".to_owned());
        assert!(decode_entry(&entry(fields)).is_err(), "missing message_id");
        let mut fields = BTreeMap::new();
        fields.insert("message_id".to_owned(), "not-a-uuid".to_owned());
        fields.insert("topic".to_owned(), "orders.created".to_owned());
        fields.insert("payload".to_owned(), "{}".to_owned());
        assert!(decode_entry(&entry(fields)).is_err(), "invalid uuid");
        let mut fields = BTreeMap::new();
        fields.insert("message_id".to_owned(), Uuid::new_v4().to_string());
        fields.insert("topic".to_owned(), "orders.created".to_owned());
        fields.insert("payload".to_owned(), "not-json".to_owned());
        assert!(decode_entry(&entry(fields)).is_err(), "invalid payload");
    }

    #[test]
    fn dead_letter_stream_names_are_scoped_to_the_topic() {
        assert_eq!(
            dead_letter_stream_name("orders.created", DEAD_LETTER_SUFFIX),
            "orders.created.dlq"
        );
    }
}
