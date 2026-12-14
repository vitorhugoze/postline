//! Topics: named collections of partition logs plus metadata.
//!
//! On disk a topic is a directory:
//!
//! ```text
//! <data-dir>/topics/<topic-name>/
//!     topic.meta          key=value metadata (partitions, created_ms)
//!     0/                  partition 0 segment files
//!     1/                  partition 1 segment files
//! ```
//!
//! The broker discovers topics by scanning `<data-dir>/topics` at
//! startup, so no central registry file can fall out of sync.

use std::fs;
use std::path::{Path, PathBuf};

use crate::error::{PostlineError, Result};
use crate::partition_log::{check_partition, PartitionLog, SegmentSummary};
use crate::record::MessageRecord;
use crate::routing::{validate_topic_name, RoundRobin};
use crate::timeutil::now_ms;

/// File name of the per-topic metadata file.
pub const TOPIC_META_FILE: &str = "topic.meta";

/// A topic with its partition logs.
pub struct Topic {
    name: String,
    dir: PathBuf,
    partitions: Vec<PartitionLog>,
    created_ms: i64,
    round_robin: RoundRobin,
}

/// Point-in-time description of a topic, for admin output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicInfo {
    /// Topic name.
    pub name: String,
    /// Number of partitions.
    pub partitions: u32,
    /// Total records across partitions.
    pub total_records: u64,
    /// Total bytes across partitions.
    pub total_bytes: u64,
    /// Creation time in epoch milliseconds.
    pub created_ms: i64,
}

/// Point-in-time description of one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionInfo {
    /// Partition index.
    pub partition: u32,
    /// Smallest retained offset.
    pub earliest_offset: u64,
    /// Offset the next record will receive.
    pub next_offset: u64,
    /// Records stored.
    pub record_count: u64,
    /// Bytes stored.
    pub size_bytes: u64,
    /// Segment files in the partition log.
    pub segment_count: usize,
}

impl Topic {
    /// Create a brand new topic under `topics_dir`.
    ///
    /// Fails with [`PostlineError::TopicAlreadyExists`] when the topic
    /// directory already contains metadata.
    pub fn create(
        topics_dir: &Path,
        name: &str,
        partitions: u32,
        segment_max_bytes: u64,
        fsync_every_records: u64,
    ) -> Result<Self> {
        validate_topic_name(name)?;
        if partitions == 0 {
            return Err(PostlineError::invalid("a topic needs at least one partition"));
        }
        let dir = topics_dir.join(name);
        if dir.join(TOPIC_META_FILE).exists() {
            return Err(PostlineError::TopicAlreadyExists(name.to_string()));
        }
        fs::create_dir_all(&dir)?;
        let created_ms = now_ms();
        write_meta(&dir, partitions, created_ms)?;
        let mut logs = Vec::new();
        for partition in 0..partitions {
            logs.push(PartitionLog::open(
                &dir.join(partition.to_string()),
                segment_max_bytes,
                fsync_every_records,
            )?);
        }
        Ok(Topic {
            name: name.to_string(),
            dir,
            partitions: logs,
            created_ms,
            round_robin: RoundRobin::new(),
        })
    }

    /// Open an existing topic directory, recovering partition logs.
    pub fn open(
        topics_dir: &Path,
        name: &str,
        segment_max_bytes: u64,
        fsync_every_records: u64,
    ) -> Result<Self> {
        let dir = topics_dir.join(name);
        let (partitions, created_ms) = read_meta(&dir)?.ok_or_else(|| {
            PostlineError::TopicNotFound(name.to_string())
        })?;
        let mut logs = Vec::new();
        for partition in 0..partitions {
            logs.push(PartitionLog::open(
                &dir.join(partition.to_string()),
                segment_max_bytes,
                fsync_every_records,
            )?);
        }
        Ok(Topic {
            name: name.to_string(),
            dir,
            partitions: logs,
            created_ms,
            round_robin: RoundRobin::new(),
        })
    }

    /// Topic name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Topic directory on disk.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Number of partitions.
    pub fn partition_count(&self) -> u32 {
        self.partitions.len() as u32
    }

    /// Creation time in epoch milliseconds.
    pub fn created_ms(&self) -> i64 {
        self.created_ms
    }

    /// Round-robin cursor used for keyless produces.
    pub fn round_robin(&self) -> &RoundRobin {
        &self.round_robin
    }

    /// Mutable access to one partition log.
    pub fn partition_mut(&mut self, partition: u32) -> Result<&mut PartitionLog> {
        check_partition(&self.name, partition, self.partition_count())?;
        Ok(&mut self.partitions[partition as usize])
    }

    /// Shared access to one partition log.
    pub fn partition(&self, partition: u32) -> Result<&PartitionLog> {
        check_partition(&self.name, partition, self.partition_count())?;
        Ok(&self.partitions[partition as usize])
    }

    /// Append a record to a specific partition, returning its offset.
    pub fn append(&mut self, partition: u32, record: &mut MessageRecord) -> Result<u64> {
        self.partition_mut(partition)?.append(record)
    }

    /// Read records from one partition starting at `offset`.
    pub fn read_from(
        &self,
        partition: u32,
        offset: u64,
        max_records: usize,
    ) -> Result<Vec<MessageRecord>> {
        self.partition(partition)?.read_from(offset, max_records)
    }

    /// Next offset (high watermark) of one partition.
    pub fn next_offset(&self, partition: u32) -> Result<u64> {
        Ok(self.partition(partition)?.next_offset())
    }

    /// Earliest retained offset of one partition.
    pub fn earliest_offset(&self, partition: u32) -> Result<u64> {
        Ok(self.partition(partition)?.earliest_offset())
    }

    /// Total records across all partitions.
    pub fn total_records(&self) -> u64 {
        self.partitions.iter().map(|log| log.record_count()).sum()
    }

    /// Total bytes across all partitions.
    pub fn total_bytes(&self) -> u64 {
        self.partitions.iter().map(|log| log.size_bytes()).sum()
    }

    /// Summary information about the whole topic.
    pub fn info(&self) -> TopicInfo {
        TopicInfo {
            name: self.name.clone(),
            partitions: self.partition_count(),
            total_records: self.total_records(),
            total_bytes: self.total_bytes(),
            created_ms: self.created_ms,
        }
    }

    /// Summary information about every partition, in index order.
    pub fn partition_infos(&self) -> Vec<PartitionInfo> {
        self.partitions
            .iter()
            .enumerate()
            .map(|(index, log)| PartitionInfo {
                partition: index as u32,
                earliest_offset: log.earliest_offset(),
                next_offset: log.next_offset(),
                record_count: log.record_count(),
                size_bytes: log.size_bytes(),
                segment_count: log.segment_count(),
            })
            .collect()
    }

    /// Segment summaries for one partition.
    pub fn segment_summaries(&self, partition: u32) -> Result<Vec<SegmentSummary>> {
        Ok(self.partition(partition)?.segment_summaries())
    }

    /// Sync every partition log to disk.
    pub fn sync(&mut self) -> Result<()> {
        for log in &mut self.partitions {
            log.sync()?;
        }
        Ok(())
    }

    /// Delete the topic directory and all of its data.
    pub fn destroy(self) -> Result<()> {
        let dir = self.dir.clone();
        drop(self);
        if dir.exists() {
            fs::remove_dir_all(&dir)?;
        }
        Ok(())
    }
}

/// Names of all topics stored under `topics_dir`, sorted.
///
/// Directories without a metadata file are ignored, as are names that
/// would not be valid topic names.
pub fn discover_topics(topics_dir: &Path) -> Result<Vec<String>> {
    if !topics_dir.exists() {
        return Ok(Vec::new());
    }
    let mut names = Vec::new();
    for entry in fs::read_dir(topics_dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        if !path.join(TOPIC_META_FILE).exists() {
            continue;
        }
        if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
            if validate_topic_name(name).is_ok() {
                names.push(name.to_string());
            }
        }
    }
    names.sort();
    Ok(names)
}

fn write_meta(dir: &Path, partitions: u32, created_ms: i64) -> Result<()> {
    let text = format!("partitions={partitions}\ncreated_ms={created_ms}\n");
    let temp = dir.join("topic.meta.tmp");
    fs::write(&temp, text)?;
    fs::rename(&temp, dir.join(TOPIC_META_FILE))?;
    Ok(())
}

fn read_meta(dir: &Path) -> Result<Option<(u32, i64)>> {
    let path = dir.join(TOPIC_META_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let text = fs::read_to_string(&path)?;
    let mut partitions: Option<u32> = None;
    let mut created_ms: i64 = 0;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            match key.trim() {
                "partitions" => {
                    partitions = value.trim().parse::<u32>().ok();
                }
                "created_ms" => {
                    created_ms = value.trim().parse::<i64>().unwrap_or(0);
                }
                _ => {}
            }
        }
    }
    match partitions {
        Some(count) if count > 0 => Ok(Some((count, created_ms))),
        _ => Err(PostlineError::invalid(format!(
            "topic metadata in {} is missing a valid partitions count",
            dir.display()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "postline-topic-{}-{label}-{unique}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn create_append_reopen() {
        let dir = temp_dir("create");
        {
            let mut topic = Topic::create(&dir, "orders", 3, 4096, 1).unwrap();
            assert_eq!(topic.partition_count(), 3);
            let mut record = MessageRecord::new(b"hello".to_vec());
            let offset = topic.append(1, &mut record).unwrap();
            assert_eq!(offset, 0);
            assert_eq!(topic.total_records(), 1);
            topic.sync().unwrap();
        }
        let topic = Topic::open(&dir, "orders", 4096, 1).unwrap();
        assert_eq!(topic.next_offset(1).unwrap(), 1);
        let records = topic.read_from(1, 0, 10).unwrap();
        assert_eq!(records[0].value_text(), Some("hello"));
        drop(topic);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn duplicate_create_fails() {
        let dir = temp_dir("duplicate");
        let _topic = Topic::create(&dir, "orders", 1, 4096, 0).unwrap();
        let result = Topic::create(&dir, "orders", 1, 4096, 0);
        assert!(matches!(
            result,
            Err(PostlineError::TopicAlreadyExists(_))
        ));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_lists_topics_sorted() {
        let dir = temp_dir("discover");
        let _a = Topic::create(&dir, "payments", 1, 4096, 0).unwrap();
        let _b = Topic::create(&dir, "orders", 2, 4096, 0).unwrap();
        fs::create_dir_all(dir.join("not-a-topic")).unwrap();
        let names = discover_topics(&dir).unwrap();
        assert_eq!(names, vec!["orders".to_string(), "payments".to_string()]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn invalid_partition_rejected() {
        let dir = temp_dir("bounds");
        let topic = Topic::create(&dir, "orders", 2, 4096, 0).unwrap();
        assert!(topic.partition(2).is_err());
        assert!(topic.next_offset(9).is_err());
        drop(topic);
        let _ = fs::remove_dir_all(&dir);
    }
}
