//! The broker core: topics, consumer groups, delivery tracking.
//!
//! [`Broker`] is the heart of postline. It owns every topic's
//! partition logs, the consumer groups with their committed offsets,
//! and the delivery tracker that drives redelivery and
//! dead-lettering. All state sits behind one mutex; operations are
//! short (append, read, bookkeeping), so a single lock keeps the
//! design simple and race-free while still serving many connections.
//!
//! The broker speaks the command language from [`crate::protocol`]
//! through [`Broker::handle_command`], and also exposes typed methods
//! for in-process use and tests.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::config::BrokerConfig;
use crate::delivery::{DeliveryKey, DeliveryOutcome, DeliveryTracker, RetryPolicy};
use crate::error::{PostlineError, Result};
use crate::group::{ConsumerGroup, GroupMember, OffsetStore};
use crate::metrics::Metrics;
use crate::protocol::{encode_record_row, err_response, ok_response, Command};
use crate::record::{validate_header_name, Header, MessageRecord};
use crate::retention::RetentionPolicy;
use crate::routing::{choose_partition, dead_letter_topic_name, validate_group_id, validate_topic_name};
use crate::timeutil::now_ms;
use crate::topic::{discover_topics, PartitionInfo, Topic, TopicInfo};

/// Result of a successful produce.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProduceResult {
    /// Partition the record landed in.
    pub partition: u32,
    /// Offset assigned to the record.
    pub offset: u64,
}

/// Full description of one topic for admin output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicDescription {
    /// Topic-level summary.
    pub info: TopicInfo,
    /// Per-partition summaries in index order.
    pub partitions: Vec<PartitionInfo>,
}

/// Lag of one group on one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionLag {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: u32,
    /// Committed offset, if the group has one.
    pub committed: Option<u64>,
    /// Next offset to be produced (high watermark).
    pub high_watermark: u64,
    /// Records waiting for the group.
    pub lag: u64,
}

/// Aggregate broker statistics for status output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerStats {
    /// Number of topics.
    pub topics: usize,
    /// Total partitions across topics.
    pub partitions: u32,
    /// Total records stored.
    pub total_records: u64,
    /// Total bytes stored.
    pub total_bytes: u64,
    /// Consumer groups known to the broker.
    pub groups: usize,
    /// Deliveries currently awaiting acknowledgement.
    pub pending_deliveries: usize,
}

struct BrokerInner {
    topics: BTreeMap<String, Topic>,
    groups: BTreeMap<String, ConsumerGroup>,
    deliveries: DeliveryTracker,
}

/// The postline broker. Cheap to clone: clones share the same state.
#[derive(Clone)]
pub struct Broker {
    config: BrokerConfig,
    topics_dir: PathBuf,
    offset_store: OffsetStore,
    metrics: Arc<Metrics>,
    inner: Arc<Mutex<BrokerInner>>,
}

impl Broker {
    /// Open a broker on the configured data directory.
    ///
    /// Creates the directory layout when missing, recovers every
    /// topic found on disk, and loads committed group offsets.
    pub fn open(config: BrokerConfig) -> Result<Self> {
        config.validate()?;
        let topics_dir = config.data_dir.join("topics");
        std::fs::create_dir_all(&topics_dir)?;
        let offset_store = OffsetStore::new(config.data_dir.join("offsets.tsv"));

        let mut topics = BTreeMap::new();
        for name in discover_topics(&topics_dir)? {
            let topic = Topic::open(
                &topics_dir,
                &name,
                config.segment_max_bytes,
                config.fsync_every_records,
            )?;
            topics.insert(name, topic);
        }

        // Rebuild group objects from persisted offsets so lag and
        // committed-offset queries work before any member rejoins.
        let mut groups: BTreeMap<String, ConsumerGroup> = BTreeMap::new();
        for ((group_id, topic, partition), offset) in offset_store.load()? {
            let group = groups
                .entry(group_id.clone())
                .or_insert_with(|| ConsumerGroup::new(group_id));
            group.commit_offset(&topic, partition, offset);
        }

        let retry_policy = RetryPolicy::new(
            config.max_delivery_attempts,
            config.redelivery_base_delay_ms,
            config.redelivery_max_delay_ms,
        );
        let metrics = Arc::new(Metrics::new());
        let total_bytes: u64 = topics.values().map(|topic| topic.total_bytes()).sum();
        metrics.set_bytes_stored(total_bytes);

        Ok(Broker {
            config,
            topics_dir,
            offset_store,
            metrics,
            inner: Arc::new(Mutex::new(BrokerInner {
                topics,
                groups,
                deliveries: DeliveryTracker::new(retry_policy),
            })),
        })
    }

    /// Broker configuration in effect.
    pub fn config(&self) -> &BrokerConfig {
        &self.config
    }

    /// Shared metrics handle.
    pub fn metrics(&self) -> Arc<Metrics> {
        Arc::clone(&self.metrics)
    }

    /// Create a topic. `partitions == 0` means the configured default.
    pub fn create_topic(&self, name: &str, partitions: u32) -> Result<TopicInfo> {
        validate_topic_name(name)?;
        let partitions = if partitions == 0 {
            self.config.default_partitions
        } else {
            partitions
        };
        if partitions > self.config.max_partitions {
            return Err(PostlineError::invalid(format!(
                "partitions {partitions} exceeds the configured maximum {}",
                self.config.max_partitions
            )));
        }
        let mut inner = self.lock();
        if inner.topics.contains_key(name) {
            return Err(PostlineError::TopicAlreadyExists(name.to_string()));
        }
        let topic = Topic::create(
            &self.topics_dir,
            name,
            partitions,
            self.config.segment_max_bytes,
            self.config.fsync_every_records,
        )?;
        let info = topic.info();
        inner.topics.insert(name.to_string(), topic);
        Ok(info)
    }

    /// Delete a topic and all of its stored data.
    pub fn delete_topic(&self, name: &str) -> Result<()> {
        let mut inner = self.lock();
        let topic = inner
            .topics
            .remove(name)
            .ok_or_else(|| PostlineError::TopicNotFound(name.to_string()))?;
        let bytes = topic.total_bytes();
        topic.destroy()?;
        self.metrics.add_bytes_stored(-(bytes as i64));
        Ok(())
    }

    /// Whether a topic exists.
    pub fn topic_exists(&self, name: &str) -> bool {
        self.lock().topics.contains_key(name)
    }

    /// Summaries of all topics, sorted by name.
    pub fn list_topics(&self) -> Vec<TopicInfo> {
        self.lock()
            .topics
            .values()
            .map(|topic| topic.info())
            .collect()
    }

    /// Full description of one topic.
    pub fn describe_topic(&self, name: &str) -> Result<TopicDescription> {
        let inner = self.lock();
        let topic = inner
            .topics
            .get(name)
            .ok_or_else(|| PostlineError::TopicNotFound(name.to_string()))?;
        Ok(TopicDescription {
            info: topic.info(),
            partitions: topic.partition_infos(),
        })
    }

    /// Publish one message.
    ///
    /// When `partition` is None the record is routed by key hash, or
    /// round-robin when it has no key. The timestamp is stamped by
    /// the broker.
    pub fn produce(
        &self,
        topic_name: &str,
        partition: Option<u32>,
        key: Option<Vec<u8>>,
        value: Vec<u8>,
        headers: Vec<Header>,
    ) -> Result<ProduceResult> {
        if value.len() > self.config.max_message_bytes {
            return Err(PostlineError::MessageTooLarge {
                size: value.len(),
                limit: self.config.max_message_bytes,
            });
        }
        for header in &headers {
            if !validate_header_name(&header.name) {
                return Err(PostlineError::invalid(format!(
                    "invalid header name: {}",
                    header.name
                )));
            }
        }
        let mut inner = self.lock();
        let topic = inner
            .topics
            .get_mut(topic_name)
            .ok_or_else(|| PostlineError::TopicNotFound(topic_name.to_string()))?;
        let partitions = topic.partition_count();
        let partition = match partition {
            Some(explicit) => {
                if explicit >= partitions {
                    return Err(PostlineError::PartitionOutOfRange {
                        topic: topic_name.to_string(),
                        partition: explicit,
                        partitions,
                    });
                }
                explicit
            }
            None => choose_partition(key.as_deref(), partitions, topic.round_robin()),
        };
        let mut record = MessageRecord {
            offset: 0,
            timestamp_ms: now_ms(),
            key,
            value,
            headers,
        };
        let bytes = record.size_bytes() as u64;
        let offset = topic.append(partition, &mut record)?;
        self.metrics.record_produced(bytes);
        self.metrics.add_bytes_stored(bytes as i64);
        Ok(ProduceResult { partition, offset })
    }

    /// Fetch records from an explicit offset.
    ///
    /// The count is capped by the configured fetch limits. Fetching
    /// beyond the high watermark returns an empty vector; fetching
    /// below the earliest retained offset resumes at the earliest
    /// retained record.
    pub fn fetch(
        &self,
        topic_name: &str,
        partition: u32,
        offset: u64,
        max_records: usize,
    ) -> Result<Vec<MessageRecord>> {
        let inner = self.lock();
        let topic = inner
            .topics
            .get(topic_name)
            .ok_or_else(|| PostlineError::TopicNotFound(topic_name.to_string()))?;
        let capped = max_records
            .min(self.config.fetch_max_records)
            .max(1);
        let mut records = topic.read_from(partition, offset, capped)?;
        // Enforce the byte budget, always keeping at least one record
        // so a single large message cannot wedge a consumer.
        let mut total_bytes = 0usize;
        let mut keep = 0usize;
        for record in &records {
            total_bytes += record.size_bytes();
            keep += 1;
            if total_bytes > self.config.fetch_max_bytes && keep > 1 {
                keep -= 1;
                break;
            }
        }
        records.truncate(keep);
        let fetched_bytes: u64 = records.iter().map(|r| r.size_bytes() as u64).sum();
        self.metrics
            .record_fetched(records.len() as u64, fetched_bytes);
        Ok(records)
    }

    /// Join (or refresh) a consumer group membership.
    ///
    /// Returns the member's partition assignment as
    /// `(topic, partition)` pairs. Topics in the subscription that do
    /// not exist yet are ignored for assignment purposes, so a group
    /// may subscribe before its topics are created.
    pub fn join_group(
        &self,
        group_id: &str,
        member_id: &str,
        topics: Vec<String>,
    ) -> Result<Vec<(String, u32)>> {
        validate_group_id(group_id)?;
        validate_group_id(member_id)?;
        for topic in &topics {
            validate_topic_name(topic)?;
        }
        let mut inner = self.lock();
        let now = now_ms();
        let group = inner
            .groups
            .entry(group_id.to_string())
            .or_insert_with(|| ConsumerGroup::new(group_id));
        group.join(GroupMember::new(member_id, topics, now));
        Ok(self.assignment_locked(&inner, group_id, member_id))
    }

    /// Refresh a member's heartbeat. False when the member is unknown.
    pub fn heartbeat(&self, group_id: &str, member_id: &str) -> bool {
        let mut inner = self.lock();
        match inner.groups.get_mut(group_id) {
            Some(group) => group.heartbeat(member_id, now_ms()),
            None => false,
        }
    }

    /// Remove a member from its group, releasing its pending
    /// deliveries for immediate redelivery to whoever takes over.
    pub fn leave_group(&self, group_id: &str, member_id: &str) -> bool {
        let mut inner = self.lock();
        let left = match inner.groups.get_mut(group_id) {
            Some(group) => group.leave(member_id),
            None => false,
        };
        if left {
            inner.deliveries.release_member(member_id, now_ms());
        }
        left
    }

    /// Current assignment for one member.
    pub fn assignment(&self, group_id: &str, member_id: &str) -> Vec<(String, u32)> {
        let inner = self.lock();
        self.assignment_locked(&inner, group_id, member_id)
    }

    fn assignment_locked(
        &self,
        inner: &BrokerInner,
        group_id: &str,
        member_id: &str,
    ) -> Vec<(String, u32)> {
        let group = match inner.groups.get(group_id) {
            Some(group) => group,
            None => return Vec::new(),
        };
        let mut topic_partitions = Vec::new();
        for topic in inner.topics.values() {
            for partition in 0..topic.partition_count() {
                topic_partitions.push((topic.name().to_string(), partition));
            }
        }
        group.assignment_for(member_id, &topic_partitions)
    }

    /// Fetch for a group member from the group's committed offset.
    ///
    /// Every returned record is registered with the delivery tracker
    /// so that ACK/NACK, visibility timeouts and dead-lettering can
    /// be applied. The committed offset does not move until ACK or
    /// COMMIT, giving at-least-once delivery.
    pub fn fetch_group(
        &self,
        group_id: &str,
        member_id: &str,
        topic_name: &str,
        partition: u32,
        max_records: usize,
    ) -> Result<Vec<MessageRecord>> {
        let start = {
            let inner = self.lock();
            let group = inner
                .groups
                .get(group_id)
                .ok_or_else(|| PostlineError::GroupNotFound(group_id.to_string()))?;
            match group.committed_offset(topic_name, partition) {
                Some(offset) => offset,
                None => {
                    let topic = inner
                        .topics
                        .get(topic_name)
                        .ok_or_else(|| PostlineError::TopicNotFound(topic_name.to_string()))?;
                    topic.earliest_offset(partition)?
                }
            }
        };
        let records = self.fetch(topic_name, partition, start, max_records)?;
        let now = now_ms();
        let mut inner = self.lock();
        if let Some(group) = inner.groups.get_mut(group_id) {
            group.heartbeat(member_id, now);
        }
        for record in &records {
            inner.deliveries.register(
                DeliveryKey::new(topic_name, partition, record.offset),
                member_id,
                now,
            );
        }
        Ok(records)
    }

    /// Commit a group's next-to-consume offset and persist it.
    pub fn commit_offset(
        &self,
        group_id: &str,
        topic_name: &str,
        partition: u32,
        offset: u64,
    ) -> Result<()> {
        validate_group_id(group_id)?;
        let mut inner = self.lock();
        if !inner.topics.contains_key(topic_name) {
            return Err(PostlineError::TopicNotFound(topic_name.to_string()));
        }
        let group = inner
            .groups
            .entry(group_id.to_string())
            .or_insert_with(|| ConsumerGroup::new(group_id));
        group.commit_offset(topic_name, partition, offset);
        let snapshot = group.clone_offsets();
        drop(inner);
        self.persist_offsets(group_id, &snapshot)?;
        self.metrics.record_commit();
        Ok(())
    }

    /// A group's committed offset, when it has one.
    pub fn committed_offset(
        &self,
        group_id: &str,
        topic_name: &str,
        partition: u32,
    ) -> Option<u64> {
        self.lock()
            .groups
            .get(group_id)
            .and_then(|group| group.committed_offset(topic_name, partition))
    }

    /// Lag rows for every topic partition the group has offsets for,
    /// plus partitions of subscribed topics.
    pub fn group_lag(&self, group_id: &str) -> Result<Vec<PartitionLag>> {
        let inner = self.lock();
        let group = inner
            .groups
            .get(group_id)
            .ok_or_else(|| PostlineError::GroupNotFound(group_id.to_string()))?;
        let mut rows = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for (topic_name, partition, _) in group.committed_offsets() {
            seen.insert((topic_name, partition));
        }
        for member in group.members() {
            for topic_name in &member.topics {
                if let Some(topic) = inner.topics.get(topic_name) {
                    for partition in 0..topic.partition_count() {
                        seen.insert((topic_name.clone(), partition));
                    }
                }
            }
        }
        for (topic_name, partition) in seen {
            if let Some(topic) = inner.topics.get(&topic_name) {
                if partition >= topic.partition_count() {
                    continue;
                }
                let high = topic.next_offset(partition)?;
                rows.push(PartitionLag {
                    lag: group.lag(&topic_name, partition, high),
                    committed: group.committed_offset(&topic_name, partition),
                    topic: topic_name,
                    partition,
                    high_watermark: high,
                });
            }
        }
        Ok(rows)
    }

    /// Acknowledge one record: clears its pending delivery and
    /// commits `offset + 1` for the group.
    pub fn ack(
        &self,
        group_id: &str,
        topic_name: &str,
        partition: u32,
        offset: u64,
    ) -> Result<DeliveryOutcome> {
        let outcome = {
            let mut inner = self.lock();
            inner
                .deliveries
                .acknowledge(&DeliveryKey::new(topic_name, partition, offset))
        };
        self.commit_offset(group_id, topic_name, partition, offset + 1)?;
        Ok(outcome)
    }

    /// Reject one record: schedules redelivery with backoff, or moves
    /// it to the dead-letter topic once attempts are exhausted.
    ///
    /// Returns a short outcome word: `redeliver`, `dead-letter`, or
    /// `unknown`.
    pub fn nack(
        &self,
        group_id: &str,
        topic_name: &str,
        partition: u32,
        offset: u64,
    ) -> Result<&'static str> {
        let _ = group_id;
        let outcome = {
            let mut inner = self.lock();
            inner
                .deliveries
                .reject(&DeliveryKey::new(topic_name, partition, offset), now_ms())
        };
        match outcome {
            DeliveryOutcome::Redeliver { .. } => {
                self.metrics.record_redelivery();
                Ok("redeliver")
            }
            DeliveryOutcome::DeadLetter { attempts } => {
                self.move_to_dead_letter(topic_name, partition, offset, attempts)?;
                self.metrics.record_dead_letter();
                Ok("dead-letter")
            }
            _ => Ok("unknown"),
        }
    }

    fn move_to_dead_letter(
        &self,
        topic_name: &str,
        partition: u32,
        offset: u64,
        attempts: u32,
    ) -> Result<()> {
        let record = {
            let inner = self.lock();
            let topic = inner
                .topics
                .get(topic_name)
                .ok_or_else(|| PostlineError::TopicNotFound(topic_name.to_string()))?;
            topic
                .partition(partition)?
                .read_one(offset)?
                .ok_or_else(|| {
                    PostlineError::invalid(format!(
                        "record {topic_name}[{partition}]@{offset} no longer retained"
                    ))
                })?
        };
        let dead_topic = dead_letter_topic_name(topic_name, &self.config.dead_letter_suffix);
        if !self.topic_exists(&dead_topic) {
            // Dead-letter topics mirror the source partition count so
            // the original partition index stays meaningful.
            let partitions = self
                .describe_topic(topic_name)
                .map(|description| description.info.partitions)
                .unwrap_or(1);
            self.create_topic(&dead_topic, partitions)?;
        }
        let mut headers = record.headers.clone();
        headers.push(Header::new("original-topic", topic_name));
        headers.push(Header::new("original-partition", partition.to_string()));
        headers.push(Header::new("original-offset", offset.to_string()));
        headers.push(Header::new("delivery-attempts", attempts.to_string()));
        self.produce(
            &dead_topic,
            Some(partition),
            record.key.clone(),
            record.value.clone(),
            headers,
        )?;
        Ok(())
    }

    /// Evict group members whose session timed out, releasing their
    /// pending deliveries. Returns how many members were evicted.
    pub fn evict_expired_members(&self) -> usize {
        let now = now_ms();
        let mut inner = self.lock();
        let mut evicted = Vec::new();
        for group in inner.groups.values_mut() {
            evicted.extend(group.evict_expired(now, self.config.group_session_timeout_ms as i64));
        }
        let count = evicted.len();
        for member_id in evicted {
            inner.deliveries.release_member(&member_id, now);
        }
        count
    }

    /// Run one retention pass over every topic partition.
    ///
    /// Returns `(segments_deleted, bytes_reclaimed)`.
    pub fn run_retention(&self) -> Result<(u64, u64)> {
        let policy = RetentionPolicy {
            max_age_ms: if self.config.retention_ms >= 0 {
                Some(self.config.retention_ms)
            } else {
                None
            },
            max_total_bytes: if self.config.retention_bytes > 0 {
                Some(self.config.retention_bytes)
            } else {
                None
            },
            min_segments_to_keep: 1,
        };
        if policy.max_age_ms.is_none() && policy.max_total_bytes.is_none() {
            return Ok((0, 0));
        }
        let now = now_ms();
        let mut inner = self.lock();
        let mut deleted = 0u64;
        let mut reclaimed = 0u64;
        for topic in inner.topics.values_mut() {
            for partition in 0..topic.partition_count() {
                let report = topic
                    .partition_mut(partition)?
                    .apply_retention(&policy, now)?;
                deleted += report.deleted_base_offsets.len() as u64;
                reclaimed += report.bytes_reclaimed;
            }
        }
        if deleted > 0 {
            self.metrics.record_retention_delete(deleted);
            self.metrics.add_bytes_stored(-(reclaimed as i64));
        }
        Ok((deleted, reclaimed))
    }

    /// Compact one partition, keeping the newest record per key.
    pub fn compact_partition(
        &self,
        topic_name: &str,
        partition: u32,
    ) -> Result<crate::partition_log::CompactionOutcome> {
        let mut inner = self.lock();
        let topic = inner
            .topics
            .get_mut(topic_name)
            .ok_or_else(|| PostlineError::TopicNotFound(topic_name.to_string()))?;
        let outcome = topic
            .partition_mut(partition)?
            .compact(Some(self.config.retention_ms.max(0)), now_ms())?;
        let delta = outcome.bytes_after as i64 - outcome.bytes_before as i64;
        self.metrics.add_bytes_stored(delta);
        Ok(outcome)
    }

    /// Aggregate statistics.
    pub fn stats(&self) -> BrokerStats {
        let inner = self.lock();
        BrokerStats {
            topics: inner.topics.len(),
            partitions: inner.topics.values().map(|t| t.partition_count()).sum(),
            total_records: inner.topics.values().map(|t| t.total_records()).sum(),
            total_bytes: inner.topics.values().map(|t| t.total_bytes()).sum(),
            groups: inner.groups.len(),
            pending_deliveries: inner.deliveries.pending_count(),
        }
    }

    /// Sync every topic log to disk (graceful shutdown path).
    pub fn sync_all(&self) -> Result<()> {
        let mut inner = self.lock();
        for topic in inner.topics.values_mut() {
            topic.sync()?;
        }
        Ok(())
    }

    fn persist_offsets(
        &self,
        group_id: &str,
        offsets: &[(String, u32, u64)],
    ) -> Result<()> {
        let mut group = ConsumerGroup::new(group_id);
        for (topic, partition, offset) in offsets {
            group.commit_offset(topic, *partition, *offset);
        }
        self.offset_store.save_group(&group)?;
        Ok(())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BrokerInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Execute one protocol command line and return the response
    /// payload (starting with `OK` or `ERR`).
    pub fn handle_command(&self, line: &str) -> String {
        let started = std::time::Instant::now();
        let result = Command::parse(line).and_then(|command| self.execute(command));
        self.metrics
            .record_request_latency_ms(started.elapsed().as_millis() as u64);
        match result {
            Ok(payload) => {
                self.metrics.request_ok();
                payload
            }
            Err(error) => {
                self.metrics.request_failed();
                err_response(&error)
            }
        }
    }

    fn execute(&self, command: Command) -> Result<String> {
        match command {
            Command::Ping => Ok(ok_response("pong", &[])),
            Command::CreateTopic { topic, partitions } => {
                let info = self.create_topic(&topic, partitions)?;
                Ok(ok_response(
                    &format!("created\t{}\t{}", info.name, info.partitions),
                    &[],
                ))
            }
            Command::DeleteTopic { topic } => {
                self.delete_topic(&topic)?;
                Ok(ok_response(&format!("deleted\t{topic}"), &[]))
            }
            Command::ListTopics => {
                let rows: Vec<String> = self
                    .list_topics()
                    .iter()
                    .map(|info| {
                        format!(
                            "{}\t{}\t{}\t{}",
                            info.name, info.partitions, info.total_records, info.total_bytes
                        )
                    })
                    .collect();
                Ok(ok_response(&rows.len().to_string(), &rows))
            }
            Command::Describe { topic } => {
                let description = self.describe_topic(&topic)?;
                let rows: Vec<String> = description
                    .partitions
                    .iter()
                    .map(|partition| {
                        format!(
                            "{}\t{}\t{}\t{}\t{}\t{}",
                            partition.partition,
                            partition.earliest_offset,
                            partition.next_offset,
                            partition.record_count,
                            partition.size_bytes,
                            partition.segment_count
                        )
                    })
                    .collect();
                Ok(ok_response(
                    &format!(
                        "{}\t{}\t{}",
                        description.info.name,
                        description.info.partitions,
                        description.info.created_ms
                    ),
                    &rows,
                ))
            }
            Command::Produce {
                topic,
                partition,
                key,
                value,
                headers,
            } => {
                let result = self.produce(&topic, partition, key, value, headers)?;
                Ok(ok_response(
                    &format!("{}\t{}", result.partition, result.offset),
                    &[],
                ))
            }
            Command::Fetch {
                topic,
                partition,
                offset,
                max_records,
            } => {
                let records = self.fetch(&topic, partition, offset, max_records)?;
                Ok(fetch_response(&records))
            }
            Command::FetchGroup {
                group,
                member,
                topic,
                partition,
                max_records,
            } => {
                let records =
                    self.fetch_group(&group, &member, &topic, partition, max_records)?;
                Ok(fetch_response(&records))
            }
            Command::Commit {
                group,
                topic,
                partition,
                offset,
            } => {
                self.commit_offset(&group, &topic, partition, offset)?;
                Ok(ok_response("committed", &[]))
            }
            Command::Committed {
                group,
                topic,
                partition,
            } => {
                let offset = self
                    .committed_offset(&group, &topic, partition)
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "-1".to_string());
                Ok(ok_response(&offset, &[]))
            }
            Command::Lag { group } => {
                let rows: Vec<String> = self
                    .group_lag(&group)?
                    .iter()
                    .map(|row| {
                        format!(
                            "{}\t{}\t{}\t{}\t{}",
                            row.topic,
                            row.partition,
                            row.committed
                                .map(|value| value.to_string())
                                .unwrap_or_else(|| "-1".to_string()),
                            row.high_watermark,
                            row.lag
                        )
                    })
                    .collect();
                Ok(ok_response(&rows.len().to_string(), &rows))
            }
            Command::Join {
                group,
                member,
                topics,
            } => {
                let assignment = self.join_group(&group, &member, topics)?;
                let rows: Vec<String> = assignment
                    .iter()
                    .map(|(topic, partition)| format!("{topic}\t{partition}"))
                    .collect();
                Ok(ok_response(&rows.len().to_string(), &rows))
            }
            Command::Heartbeat { group, member } => {
                if self.heartbeat(&group, &member) {
                    Ok(ok_response("alive", &[]))
                } else {
                    Err(PostlineError::GroupNotFound(group))
                }
            }
            Command::Leave { group, member } => {
                self.leave_group(&group, &member);
                Ok(ok_response("left", &[]))
            }
            Command::Ack {
                group,
                topic,
                partition,
                offset,
            } => {
                self.ack(&group, &topic, partition, offset)?;
                Ok(ok_response("acknowledged", &[]))
            }
            Command::Nack {
                group,
                topic,
                partition,
                offset,
            } => {
                let outcome = self.nack(&group, &topic, partition, offset)?;
                Ok(ok_response(outcome, &[]))
            }
            Command::Metrics => {
                let snapshot = self.metrics.snapshot();
                let stats = self.stats();
                let mut rows: Vec<String> = snapshot
                    .render_text()
                    .lines()
                    .map(|line| line.to_string())
                    .collect();
                rows.push(format!("topics={}", stats.topics));
                rows.push(format!("partitions={}", stats.partitions));
                rows.push(format!("total_records={}", stats.total_records));
                rows.push(format!("groups={}", stats.groups));
                rows.push(format!("pending_deliveries={}", stats.pending_deliveries));
                Ok(ok_response(&rows.len().to_string(), &rows))
            }
            Command::RetentionRun => {
                let (deleted, reclaimed) = self.run_retention()?;
                Ok(ok_response(&format!("{deleted}\t{reclaimed}"), &[]))
            }
            Command::Compact { topic, partition } => {
                let outcome = self.compact_partition(&topic, partition)?;
                Ok(ok_response(
                    &format!(
                        "{}\t{}\t{}",
                        outcome.records_before,
                        outcome.records_after,
                        outcome.records_dropped
                    ),
                    &[],
                ))
            }
        }
    }
}

fn fetch_response(records: &[MessageRecord]) -> String {
    let rows: Vec<String> = records.iter().map(encode_record_row).collect();
    ok_response(&rows.len().to_string(), &rows)
}

/// Small extension trait so the broker can snapshot group offsets
/// without holding the lock during file IO.
trait CloneOffsets {
    fn clone_offsets(&self) -> Vec<(String, u32, u64)>;
}

impl CloneOffsets for ConsumerGroup {
    fn clone_offsets(&self) -> Vec<(String, u32, u64)> {
        self.committed_offsets()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_broker(label: &str) -> (Broker, PathBuf) {
        let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "postline-broker-{}-{label}-{unique}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut config = BrokerConfig::default();
        config.data_dir = dir.clone();
        config.segment_max_bytes = 8192;
        config.max_delivery_attempts = 2;
        config.redelivery_base_delay_ms = 10;
        let broker = Broker::open(config).unwrap();
        (broker, dir)
    }

    #[test]
    fn produce_fetch_round_trip_with_routing() {
        let (broker, dir) = temp_broker("produce");
        broker.create_topic("orders", 4).unwrap();
        let first = broker
            .produce(
                "orders",
                None,
                Some(b"order-42".to_vec()),
                b"created".to_vec(),
                vec![Header::new("source", "checkout")],
            )
            .unwrap();
        let second = broker
            .produce(
                "orders",
                None,
                Some(b"order-42".to_vec()),
                b"paid".to_vec(),
                Vec::new(),
            )
            .unwrap();
        // Same key routes to the same partition, offsets increase.
        assert_eq!(first.partition, second.partition);
        assert_eq!(second.offset, first.offset + 1);
        let records = broker
            .fetch("orders", first.partition, 0, 10)
            .unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].header("source"), Some("checkout"));
        assert!(records[0].timestamp_ms > 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn protocol_commands_end_to_end() {
        let (broker, dir) = temp_broker("protocol");
        assert!(broker.handle_command("PING").contains("pong"));
        assert!(broker
            .handle_command("CREATE_TOPIC\torders\t2")
            .starts_with("OK"));
        let produced = broker.handle_command("PRODUCE\torders\t-1\t-\taGVsbG8=\t-");
        assert!(produced.starts_with("OK"), "got {produced}");
        let fetched = broker.handle_command("FETCH\torders\t0\t0\t10");
        // Keyless produce may land on either partition; check both.
        let fetched_other = broker.handle_command("FETCH\torders\t1\t0\t10");
        assert!(fetched.contains("aGVsbG8=") || fetched_other.contains("aGVsbG8="));
        let missing = broker.handle_command("FETCH\tnope\t0\t0\t10");
        assert!(missing.starts_with("ERR\ttopic_not_found"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn group_commit_and_lag() {
        let (broker, dir) = temp_broker("group");
        broker.create_topic("orders", 1).unwrap();
        for i in 0..5 {
            broker
                .produce("orders", Some(0), None, format!("m{i}").into_bytes(), Vec::new())
                .unwrap();
        }
        let assignment = broker
            .join_group("billing", "member-1", vec!["orders".to_string()])
            .unwrap();
        assert_eq!(assignment, vec![("orders".to_string(), 0)]);
        let records = broker
            .fetch_group("billing", "member-1", "orders", 0, 3)
            .unwrap();
        assert_eq!(records.len(), 3);
        broker.ack("billing", "orders", 0, records[2].offset).unwrap();
        assert_eq!(broker.committed_offset("billing", "orders", 0), Some(3));
        let lag = broker.group_lag("billing").unwrap();
        assert_eq!(lag[0].lag, 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn nack_until_dead_letter() {
        let (broker, dir) = temp_broker("dead");
        broker.create_topic("orders", 1).unwrap();
        broker
            .produce("orders", Some(0), Some(b"order-1".to_vec()), b"bad".to_vec(), Vec::new())
            .unwrap();
        broker
            .join_group("billing", "member-1", vec!["orders".to_string()])
            .unwrap();
        // max_delivery_attempts = 2 in the test config.
        for _ in 0..2 {
            let records = broker
                .fetch_group("billing", "member-1", "orders", 0, 1)
                .unwrap();
            assert_eq!(records.len(), 1);
            let outcome = broker.nack("billing", "orders", 0, records[0].offset).unwrap();
            assert!(outcome == "redeliver" || outcome == "dead-letter");
        }
        assert!(broker.topic_exists("orders.dead"));
        let dead = broker.fetch("orders.dead", 0, 0, 10).unwrap();
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].header("original-topic"), Some("orders"));
        assert_eq!(dead[0].value_text(), Some("bad"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn offsets_survive_reopen() {
        let (broker, dir) = temp_broker("reopen");
        broker.create_topic("orders", 1).unwrap();
        broker
            .produce("orders", Some(0), None, b"hello".to_vec(), Vec::new())
            .unwrap();
        broker.commit_offset("billing", "orders", 0, 1).unwrap();
        broker.sync_all().unwrap();
        drop(broker);

        let mut config = BrokerConfig::default();
        config.data_dir = dir.clone();
        let broker = Broker::open(config).unwrap();
        assert!(broker.topic_exists("orders"));
        assert_eq!(broker.committed_offset("billing", "orders", 0), Some(1));
        let records = broker.fetch("orders", 0, 0, 10).unwrap();
        assert_eq!(records[0].value_text(), Some("hello"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn message_size_limit_enforced() {
        let (broker, dir) = temp_broker("size");
        broker.create_topic("orders", 1).unwrap();
        let big = vec![b'x'; broker.config().max_message_bytes + 1];
        let result = broker.produce("orders", Some(0), None, big, Vec::new());
        assert!(matches!(
            result,
            Err(PostlineError::MessageTooLarge { .. })
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
