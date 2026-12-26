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

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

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
const MAX_AUTOCLAIM_PAGES: usize = 16;
const RECLAIM_CURSOR_TTL: Duration = Duration::from_secs(15 * 60);
type ReclaimCursorKey = (String, String, String);
type ReclaimCursorStore = Arc<Mutex<HashMap<ReclaimCursorKey, ReclaimCursorState>>>;

#[derive(Clone, Debug)]
struct ReclaimCursorState {
    cursor: String,
    generation: u64,
    active_calls: usize,
    last_used: Instant,
}

impl ReclaimCursorState {
    fn new() -> Self {
        Self {
            cursor: "0-0".to_owned(),
            generation: 0,
            active_calls: 0,
            last_used: Instant::now(),
        }
    }
}

struct ReclaimCursorGuard {
    store: ReclaimCursorStore,
    key: ReclaimCursorKey,
}

impl Drop for ReclaimCursorGuard {
    fn drop(&mut self) {
        let mut cursors = self
            .store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let remove = if let Some(state) = cursors.get_mut(&self.key) {
            state.active_calls = state.active_calls.saturating_sub(1);
            state.active_calls == 0 && state.cursor == "0-0"
        } else {
            false
        };
        if remove {
            cursors.remove(&self.key);
        }
    }
}

/// Joins a topic and a dead-letter suffix.
pub fn dead_letter_stream_name(topic: &str, suffix: &str) -> String {
    format!("{topic}{suffix}")
}

/// Redis Streams client shared by producers and consumers.
#[derive(Clone)]
pub struct RedisStreams {
    connection: ConnectionManager,
    dead_letter_suffix: String,
    // Keep active generations so stale concurrent calls cannot restore old cursors.
    reclaim_cursors: ReclaimCursorStore,
}

impl std::fmt::Debug for RedisStreams {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RedisStreams")
            .field("dead_letter_suffix", &self.dead_letter_suffix)
            .finish_non_exhaustive()
    }
}

fn storage<E>(source: E, operation: &'static str) -> MessagingError
where
    E: std::error::Error + Send + Sync + 'static,
{
    MessagingError::Storage {
        operation,
        source: Box::new(source),
    }
}

fn missing_stream_field(field: &'static str) -> MessagingError {
    storage(
        std::io::Error::new(std::io::ErrorKind::InvalidData, field),
        "decode stream entry",
    )
}

impl RedisStreams {
    /// Connects to `redis://` or `rediss://` and keeps the connection alive.
    pub async fn connect(url: &str) -> Result<Self, MessagingError> {
        let client =
            redis::Client::open(url).map_err(|source| storage(source, "open Redis client"))?;
        let connection = client
            .get_connection_manager()
            .await
            .map_err(|source| storage(source, "connect to Redis"))?;
        Ok(Self {
            connection,
            dead_letter_suffix: DEAD_LETTER_SUFFIX.to_owned(),
            reclaim_cursors: Arc::default(),
        })
    }

    pub fn dead_letter_stream(&self, topic: &str) -> String {
        dead_letter_stream_name(topic, &self.dead_letter_suffix)
    }

    /// Creates the consumer group if it does not exist, starting at the oldest
    /// retained entry (`MKSTREAM` included).
    pub async fn ensure_group(&self, stream: &str, group: &str) -> Result<(), MessagingError> {
        let mut connection = self.connection.clone();
        match connection
            .xgroup_create_mkstream(stream, group, "0-0")
            .await
        {
            Ok(()) => Ok(()),
            Err(error) if error.code() == Some("BUSYGROUP") => Ok(()),
            Err(error) => Err(storage(error, "create Redis consumer group")),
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
            .map_err(|source| storage(source, "Redis XADD failed"))
    }

    /// Reads new (never delivered) entries for a consumer.
    pub async fn read_new(
        &self,
        stream: &str,
        group: &str,
        consumer: &str,
        count: usize,
    ) -> Result<Vec<(String, InboundMessage)>, MessagingError> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let options = StreamReadOptions::default()
            .group(group, consumer)
            .count(count.clamp(1, 1_000));
        let mut connection = self.connection.clone();
        let reply: StreamReadReply = connection
            .xread_options(&[stream], &[">"], &options)
            .await
            .map_err(|source| storage(source, "Redis XREADGROUP failed"))?;
        let mut messages = Vec::new();
        for key in reply.keys {
            for entry in key.ids {
                match decode_entry(&entry) {
                    Ok(message) => messages.push((entry.id, message)),
                    Err(error) => {
                        self.dead_letter_raw_entry(stream, group, &entry, &error.to_string())
                            .await?;
                    }
                }
            }
        }
        Ok(messages)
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
            .map_err(|source| storage(source, "Redis XACK failed"))?;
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
        if count == 0 {
            return Ok(Vec::new());
        }
        let limit = count.min(1_000);
        let key = (stream.to_owned(), group.to_owned(), consumer.to_owned());
        let mut connection = self.connection.clone();
        let state = {
            let mut cursors = self
                .reclaim_cursors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cursors.retain(|_, state| {
                state.active_calls > 0 || state.last_used.elapsed() < RECLAIM_CURSOR_TTL
            });
            let state = cursors
                .entry(key.clone())
                .or_insert_with(ReclaimCursorState::new);
            state.active_calls = state.active_calls.saturating_add(1);
            state.last_used = Instant::now();
            state.clone()
        };
        let _cursor_guard = ReclaimCursorGuard {
            store: Arc::clone(&self.reclaim_cursors),
            key: key.clone(),
        };
        let mut cursor = state.cursor;
        let generation = state.generation;
        let mut reclaimed = Vec::with_capacity(limit);
        for _ in 0..MAX_AUTOCLAIM_PAGES {
            let reply: StreamAutoClaimReply = connection
                .xautoclaim_options(
                    stream,
                    group,
                    consumer,
                    min_idle_millis,
                    &cursor,
                    StreamAutoClaimOptions::default().count(limit - reclaimed.len()),
                )
                .await
                .map_err(|source| storage(source, "Redis XAUTOCLAIM failed"))?;
            for entry in &reply.claimed {
                match decode_entry(entry) {
                    Ok(message) => reclaimed.push((entry.id.clone(), message)),
                    Err(error) => {
                        self.dead_letter_raw_entry(stream, group, entry, &error.to_string())
                            .await?;
                    }
                }
            }

            let next_cursor = reply.next_stream_id;
            {
                let mut cursors = self
                    .reclaim_cursors
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let stored = cursors
                    .entry(key.clone())
                    .or_insert_with(ReclaimCursorState::new);
                if stored.generation == generation && stored.cursor == cursor {
                    if next_cursor == "0-0" {
                        stored.cursor = "0-0".to_owned();
                        stored.generation = stored.generation.saturating_add(1);
                    } else {
                        stored.cursor = next_cursor.clone();
                    }
                    stored.last_used = Instant::now();
                }
            }
            if reclaimed.len() >= limit || next_cursor == "0-0" || next_cursor == cursor {
                break;
            }
            cursor = next_cursor;
        }
        Ok(reclaimed)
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
            .map_err(|source| storage(source, "Redis dead-letter XADD failed"))?;
        self.ack(stream, group, entry_id).await
    }

    async fn dead_letter_raw_entry(
        &self,
        stream: &str,
        group: &str,
        entry: &StreamId,
        failure: &str,
    ) -> Result<(), MessagingError> {
        let raw_fields = entry
            .map
            .iter()
            .map(|(key, value)| {
                let value = redis::from_redis_value::<String>(value)
                    .unwrap_or_else(|_| format!("{value:?}"));
                (key.clone(), value)
            })
            .collect::<BTreeMap<_, _>>();
        let mut fields = BTreeMap::new();
        fields.insert("failure".to_owned(), failure.to_owned());
        fields.insert("origin_stream".to_owned(), stream.to_owned());
        fields.insert("origin_entry".to_owned(), entry.id.clone());
        fields.insert(
            "raw_fields".to_owned(),
            serde_json::to_string(&raw_fields)
                .map_err(|source| storage(source, "encode poison stream entry"))?,
        );

        let dead_letter = self.dead_letter_stream(stream);
        let mut connection = self.connection.clone();
        connection
            .xadd_map::<_, _, _, String>(&dead_letter, "*", &fields)
            .await
            .map_err(|source| storage(source, "Redis dead-letter XADD failed"))?;
        self.ack(stream, group, &entry.id).await
    }

    /// **M-011 (at-least-once):** replay is append then XDEL (non-atomic);
    /// XDEL failure after append yields duplicate replay.
    ///
    /// Replays up to `limit` dead letters back into their origin streams and
    /// deletes the replayed dead-letter entries.
    pub async fn replay_dead_letters(
        &self,
        topic: &str,
        limit: usize,
    ) -> Result<usize, MessagingError> {
        if limit == 0 {
            return Ok(0);
        }
        let dead_letter = self.dead_letter_stream(topic);
        let mut connection = self.connection.clone();
        let entries: StreamRangeReply = connection
            .xrange_count(&dead_letter, "-", "+", limit.clamp(1, 1_000))
            .await
            .map_err(|source| storage(source, "Redis dead-letter read failed"))?;
        let mut replayed = 0;
        for entry in entries.ids {
            let message = decode_entry(&entry)?;
            let origin: Option<String> = entry.get("origin_stream");
            let stream = origin.unwrap_or_else(|| message.topic.clone());
            self.append(&stream, &message).await?;
            let _: u64 = connection
                .xdel(&dead_letter, &[entry.id.as_str()])
                .await
                .map_err(|source| storage(source, "delete Redis dead-letter entry"))?;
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
            .map_err(|source| storage(source, "encode message payload"))?,
    );
    if let Some(tenant) = &message.tenant {
        fields.insert("tenant".to_owned(), tenant.clone());
    }
    if !message.headers.is_empty() {
        fields.insert(
            "headers".to_owned(),
            serde_json::to_string(&message.headers)
                .map_err(|source| storage(source, "encode message headers"))?,
        );
    }
    Ok(fields)
}

/// Decodes one stream entry into a message.
pub fn decode_entry(entry: &StreamId) -> Result<InboundMessage, MessagingError> {
    let id: String = entry
        .get("message_id")
        .ok_or_else(|| missing_stream_field("message_id"))?;
    let topic: String = entry
        .get("topic")
        .ok_or_else(|| missing_stream_field("topic"))?;
    let payload: String = entry
        .get("payload")
        .ok_or_else(|| missing_stream_field("payload"))?;
    let tenant: Option<String> = entry.get("tenant");
    let headers: Option<String> = entry.get("headers");
    Ok(InboundMessage {
        id: Uuid::parse_str(&id).map_err(|source| storage(source, "stream entry id is invalid"))?,
        topic,
        payload: serde_json::from_str(&payload)
            .map_err(|source| storage(source, "stream payload is invalid"))?,
        tenant,
        headers: headers
            .map(|headers| {
                serde_json::from_str(&headers)
                    .map_err(|source| storage(source, "stream headers are invalid"))
            })
            .unwrap_or_else(|| Ok(BTreeMap::new()))?,
    })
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
