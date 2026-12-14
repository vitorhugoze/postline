//! One partition's durable log: a chain of append-only segments.
//!
//! A partition log owns a directory. Inside it, each segment is a pair
//! of files named after the segment's base offset. Appends always go
//! to the newest segment; when it grows past the configured size the
//! log rolls to a fresh segment. Reads span segment boundaries.
//!
//! Retention deletes whole old segments. Compaction rewrites the log
//! keeping only the newest record for each key.

use std::fs;
use std::path::{Path, PathBuf};

use crate::error::{PostlineError, Result};
use crate::record::MessageRecord;
use crate::retention::{
    plan_compaction, plan_retention, CompactionInput, RetentionPolicy, RetentionReport,
    SegmentInfo,
};
use crate::segment::{delete_segment_files, list_segment_bases, Segment};

/// Summary of one segment, for describe and metrics output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentSummary {
    /// Offset of the first record in the segment.
    pub base_offset: u64,
    /// Offset the next record in this segment would receive.
    pub next_offset: u64,
    /// Records stored in the segment.
    pub record_count: u64,
    /// Bytes on disk for the segment data file.
    pub size_bytes: u64,
}

/// Outcome of a compaction pass over a partition log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionOutcome {
    /// Records present before compaction.
    pub records_before: u64,
    /// Records kept after compaction.
    pub records_after: u64,
    /// Records dropped as superseded or expired tombstones.
    pub records_dropped: u64,
    /// Bytes before compaction.
    pub bytes_before: u64,
    /// Bytes after compaction.
    pub bytes_after: u64,
}

/// Append-only log for a single topic partition.
pub struct PartitionLog {
    dir: PathBuf,
    segments: Vec<Segment>,
    segment_max_bytes: u64,
    fsync_every_records: u64,
    appends_since_sync: u64,
}

impl PartitionLog {
    /// Open (creating if needed) the partition log stored in `dir`.
    ///
    /// Existing segments are recovered in base-offset order. Gaps
    /// between segments are tolerated: they arise naturally after
    /// retention deletes old segments, and reads simply skip them.
    pub fn open(
        dir: &Path,
        segment_max_bytes: u64,
        fsync_every_records: u64,
    ) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let bases = list_segment_bases(dir)?;
        let mut segments = Vec::new();
        for base in bases {
            segments.push(Segment::open(dir, base, segment_max_bytes)?);
        }
        if segments.is_empty() {
            segments.push(Segment::open(dir, 0, segment_max_bytes)?);
        }
        // Drop empty trailing segments left by an interrupted roll,
        // keeping at least one segment so appends have a home.
        while segments.len() > 1 {
            let last = segments.last().unwrap();
            let previous_next = segments[segments.len() - 2].next_offset();
            if last.is_empty() && last.base_offset() > previous_next {
                let base = last.base_offset();
                segments.pop();
                delete_segment_files(dir, base)?;
            } else {
                break;
            }
        }
        Ok(PartitionLog {
            dir: dir.to_path_buf(),
            segments,
            segment_max_bytes,
            fsync_every_records,
            appends_since_sync: 0,
        })
    }

    /// Directory holding this partition's segment files.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Smallest offset still retained.
    pub fn earliest_offset(&self) -> u64 {
        self.segments
            .first()
            .map(|segment| segment.base_offset())
            .unwrap_or(0)
    }

    /// Offset the next appended record will receive.
    pub fn next_offset(&self) -> u64 {
        self.segments
            .last()
            .map(|segment| segment.next_offset())
            .unwrap_or(0)
    }

    /// Total records currently stored across all segments.
    pub fn record_count(&self) -> u64 {
        self.segments.iter().map(|s| s.record_count()).sum()
    }

    /// Total bytes of segment data files.
    pub fn size_bytes(&self) -> u64 {
        self.segments.iter().map(|s| s.size_bytes()).sum()
    }

    /// Number of segment files in the chain.
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Summaries of every segment, oldest first.
    pub fn segment_summaries(&self) -> Vec<SegmentSummary> {
        self.segments
            .iter()
            .map(|segment| SegmentSummary {
                base_offset: segment.base_offset(),
                next_offset: segment.next_offset(),
                record_count: segment.record_count(),
                size_bytes: segment.size_bytes(),
            })
            .collect()
    }

    fn segment_infos(&self) -> Vec<SegmentInfo> {
        self.segments
            .iter()
            .map(|segment| SegmentInfo {
                base_offset: segment.base_offset(),
                next_offset: segment.next_offset(),
                size_bytes: segment.size_bytes(),
                oldest_timestamp_ms: segment.oldest_timestamp_ms().unwrap_or(i64::MAX),
                newest_timestamp_ms: segment.newest_timestamp_ms().unwrap_or(i64::MAX),
            })
            .collect()
    }

    /// Append a record, assigning it the next offset.
    ///
    /// The record's `offset` field is overwritten. Returns the
    /// assigned offset. Rolls to a new segment first when the active
    /// segment is full.
    pub fn append(&mut self, record: &mut MessageRecord) -> Result<u64> {
        if self.segments.last().map(|s| s.is_full()).unwrap_or(false) {
            self.roll_segment()?;
        }
        let offset = self.next_offset();
        record.offset = offset;
        let active = self.segments.last_mut().expect("at least one segment");
        active.append(record)?;
        self.appends_since_sync += 1;
        if self.fsync_every_records > 0
            && self.appends_since_sync >= self.fsync_every_records
        {
            self.sync()?;
        }
        Ok(offset)
    }

    /// Force a roll to a fresh segment at the current next offset.
    ///
    /// Returns true when a new segment was created. Rolling an empty
    /// active segment is a no-op and returns false.
    pub fn roll_segment(&mut self) -> Result<bool> {
        let active_empty = self.segments.last().map(|s| s.is_empty()).unwrap_or(true);
        if active_empty {
            return Ok(false);
        }
        if let Some(active) = self.segments.last_mut() {
            active.sync()?;
        }
        let base = self.next_offset();
        let segment = Segment::open(&self.dir, base, self.segment_max_bytes)?;
        self.segments.push(segment);
        self.appends_since_sync = 0;
        Ok(true)
    }

    /// Read up to `max_records` records starting at `offset`.
    ///
    /// If `offset` falls in a gap left by retention or compaction,
    /// reading resumes at the next retained record. Reading at or
    /// beyond the next offset returns an empty vector.
    pub fn read_from(&self, offset: u64, max_records: usize) -> Result<Vec<MessageRecord>> {
        let mut out = Vec::new();
        if max_records == 0 {
            return Ok(out);
        }
        for segment in &self.segments {
            if segment.next_offset() <= offset {
                continue;
            }
            let start = offset.max(segment.base_offset());
            let remaining = max_records - out.len();
            let mut batch = segment.read_from(start, remaining)?;
            out.append(&mut batch);
            if out.len() >= max_records {
                break;
            }
        }
        Ok(out)
    }

    /// Read a single record by offset, if it is still retained.
    pub fn read_one(&self, offset: u64) -> Result<Option<MessageRecord>> {
        for segment in &self.segments {
            if offset >= segment.base_offset() && offset < segment.next_offset() {
                return Ok(segment.read_one(offset)?);
            }
        }
        Ok(None)
    }

    /// Whether an offset is inside the retained range.
    pub fn contains_offset(&self, offset: u64) -> bool {
        offset >= self.earliest_offset() && offset < self.next_offset()
    }

    /// Flush and sync the active segment to disk.
    pub fn sync(&mut self) -> Result<()> {
        if let Some(active) = self.segments.last_mut() {
            active.sync()?;
        }
        self.appends_since_sync = 0;
        Ok(())
    }

    /// Apply a retention policy, deleting whole old segments.
    ///
    /// The active segment is never deleted. Returns a report of what
    /// was removed.
    pub fn apply_retention(
        &mut self,
        policy: &RetentionPolicy,
        now_ms: i64,
    ) -> Result<RetentionReport> {
        let infos = self.segment_infos();
        let report = plan_retention(&infos, policy, now_ms);
        if report.deleted_base_offsets.is_empty() {
            return Ok(report);
        }
        let doomed: std::collections::HashSet<u64> =
            report.deleted_base_offsets.iter().copied().collect();
        let mut kept = Vec::new();
        for segment in self.segments.drain(..) {
            if doomed.contains(&segment.base_offset()) {
                delete_segment_files(&self.dir, segment.base_offset())?;
            } else {
                kept.push(segment);
            }
        }
        if kept.is_empty() {
            // Retention planning protects the active segment, so this
            // is only a defensive fallback.
            kept.push(Segment::open(
                &self.dir,
                self.next_offset(),
                self.segment_max_bytes,
            )?);
        }
        self.segments = kept;
        Ok(report)
    }

    /// Compact the log, keeping only the newest record per key.
    ///
    /// Keyless records are always kept. A newest record with an empty
    /// value acts as a tombstone: it is dropped once it is older than
    /// `tombstone_retention_ms` (when provided). Offsets of kept
    /// records are preserved, so consumer positions stay meaningful;
    /// gaps appear where records were dropped.
    ///
    /// Implementation: read everything, plan, write kept records to a
    /// staging directory, then swap directories. The original log
    /// stays intact if anything fails before the swap.
    pub fn compact(
        &mut self,
        tombstone_retention_ms: Option<i64>,
        now_ms: i64,
    ) -> Result<CompactionOutcome> {
        let bytes_before = self.size_bytes();
        let all = self.read_from(self.earliest_offset(), usize::MAX)?;
        let records_before = all.len() as u64;
        let inputs: Vec<CompactionInput> = all
            .iter()
            .map(|record| CompactionInput {
                offset: record.offset,
                key: record.key.clone(),
                timestamp_ms: record.timestamp_ms,
                is_tombstone: record.key.is_some() && record.value.is_empty(),
            })
            .collect();
        let plan = plan_compaction(&inputs, tombstone_retention_ms, now_ms);
        let keep: std::collections::HashSet<u64> = plan.keep_offsets.iter().copied().collect();
        let kept_records: Vec<MessageRecord> = all
            .into_iter()
            .filter(|record| keep.contains(&record.offset))
            .collect();
        let records_after = kept_records.len() as u64;

        if records_after == records_before {
            return Ok(CompactionOutcome {
                records_before,
                records_after,
                records_dropped: 0,
                bytes_before,
                bytes_after: bytes_before,
            });
        }

        let staging = self.dir.with_extension("compacting");
        if staging.exists() {
            fs::remove_dir_all(&staging)?;
        }
        fs::create_dir_all(&staging)?;
        let write_result = (|| -> Result<()> {
            let mut current: Option<Segment> = None;
            for record in &kept_records {
                let need_new = match &current {
                    None => true,
                    Some(segment) => segment.is_full(),
                };
                if need_new {
                    if let Some(mut segment) = current.take() {
                        segment.sync()?;
                    }
                    current = Some(Segment::open(
                        &staging,
                        record.offset,
                        self.segment_max_bytes,
                    )?);
                }
                current.as_mut().unwrap().append(record)?;
            }
            if let Some(mut segment) = current.take() {
                segment.sync()?;
            }
            Ok(())
        })();
        if let Err(err) = write_result {
            let _ = fs::remove_dir_all(&staging);
            return Err(err);
        }

        // Swap: move current segment files aside, move staged files in.
        let backup = self.dir.with_extension("pre-compaction");
        if backup.exists() {
            fs::remove_dir_all(&backup)?;
        }
        fs::create_dir_all(&backup)?;
        for base in list_segment_bases(&self.dir)? {
            for extension in ["log", "index"] {
                let from = self.dir.join(format!("{base:020}.{extension}"));
                if from.exists() {
                    fs::rename(&from, backup.join(format!("{base:020}.{extension}")))?;
                }
            }
        }
        for base in list_segment_bases(&staging)? {
            for extension in ["log", "index"] {
                let from = staging.join(format!("{base:020}.{extension}"));
                if from.exists() {
                    fs::rename(&from, self.dir.join(format!("{base:020}.{extension}")))?;
                }
            }
        }
        let _ = fs::remove_dir_all(&staging);
        let _ = fs::remove_dir_all(&backup);

        // Reopen from disk so in-memory state matches the new files.
        // If every record was dropped, start a fresh segment at the
        // previous next offset so offsets never go backwards.
        let previous_next = self.next_offset();
        let reopened = PartitionLog::open(&self.dir, self.segment_max_bytes, self.fsync_every_records)?;
        *self = reopened;
        if self.record_count() == 0 && self.next_offset() < previous_next {
            let base = previous_next;
            self.segments.clear();
            delete_segment_files(&self.dir, 0).ok();
            self.segments
                .push(Segment::open(&self.dir, base, self.segment_max_bytes)?);
        }

        Ok(CompactionOutcome {
            records_before,
            records_after,
            records_dropped: records_before - records_after,
            bytes_before,
            bytes_after: self.size_bytes(),
        })
    }

    /// Delete every segment file and reset the log to empty.
    ///
    /// Used when a topic is deleted. The directory itself is removed.
    pub fn destroy(self) -> Result<()> {
        let dir = self.dir.clone();
        drop(self);
        if dir.exists() {
            fs::remove_dir_all(&dir)?;
        }
        Ok(())
    }
}

/// Validate that a partition index is inside a topic's partition count.
pub fn check_partition(topic: &str, partition: u32, partitions: u32) -> Result<()> {
    if partition >= partitions {
        return Err(PostlineError::PartitionOutOfRange {
            topic: topic.to_string(),
            partition,
            partitions,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "postline-partition-log-{}-{label}-{unique}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn record(value: &str) -> MessageRecord {
        let mut record = MessageRecord::new(value.as_bytes().to_vec());
        record.timestamp_ms = 1_700_000_000_000;
        record
    }

    #[test]
    fn append_and_read_across_segments() {
        let dir = temp_dir("append");
        // Tiny segments force several rolls.
        let mut log = PartitionLog::open(&dir, 220, 0).unwrap();
        for i in 0..30 {
            let mut rec = record(&format!("message-{i}"));
            let offset = log.append(&mut rec).unwrap();
            assert_eq!(offset, i);
        }
        assert!(log.segment_count() > 1);
        assert_eq!(log.next_offset(), 30);
        assert_eq!(log.record_count(), 30);
        let all = log.read_from(0, 100).unwrap();
        assert_eq!(all.len(), 30);
        assert_eq!(all[29].value_text(), Some("message-29"));
        let tail = log.read_from(27, 100).unwrap();
        assert_eq!(tail.len(), 3);
        assert_eq!(log.read_one(5).unwrap().unwrap().value_text(), Some("message-5"));
        assert!(log.read_one(30).unwrap().is_none());
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reopen_recovers_offsets() {
        let dir = temp_dir("reopen");
        {
            let mut log = PartitionLog::open(&dir, 4096, 1).unwrap();
            for i in 0..5 {
                log.append(&mut record(&format!("value-{i}"))).unwrap();
            }
            log.sync().unwrap();
        }
        let mut log = PartitionLog::open(&dir, 4096, 1).unwrap();
        assert_eq!(log.next_offset(), 5);
        let offset = log.append(&mut record("value-5")).unwrap();
        assert_eq!(offset, 5);
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn retention_deletes_old_segments_only() {
        let dir = temp_dir("retention");
        let mut log = PartitionLog::open(&dir, 220, 0).unwrap();
        for i in 0..40 {
            let mut rec = record(&format!("message-{i}"));
            rec.timestamp_ms = 1_000;
            log.append(&mut rec).unwrap();
        }
        let before = log.segment_count();
        assert!(before > 2);
        let policy = RetentionPolicy {
            max_age_ms: Some(1_000),
            max_total_bytes: None,
            min_segments_to_keep: 1,
        };
        let report = log.apply_retention(&policy, 1_000_000).unwrap();
        assert!(!report.deleted_base_offsets.is_empty());
        assert_eq!(log.segment_count(), 1);
        assert!(log.earliest_offset() > 0);
        // Reading from 0 resumes at the earliest retained record.
        let remaining = log.read_from(0, 100).unwrap();
        assert!(!remaining.is_empty());
        assert_eq!(remaining[0].offset, log.earliest_offset());
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_keeps_latest_per_key() {
        let dir = temp_dir("compact");
        let mut log = PartitionLog::open(&dir, 1_000_000, 0).unwrap();
        for (key, value) in [
            ("order-1", "created"),
            ("order-2", "created"),
            ("order-1", "paid"),
            ("order-1", "shipped"),
            ("order-2", "paid"),
        ] {
            let mut rec = MessageRecord::with_key(key.as_bytes().to_vec(), value.as_bytes().to_vec());
            rec.timestamp_ms = 5_000;
            log.append(&mut rec).unwrap();
        }
        // One keyless record must survive compaction.
        log.append(&mut record("keyless")).unwrap();
        let outcome = log.compact(None, 6_000).unwrap();
        assert_eq!(outcome.records_before, 6);
        assert_eq!(outcome.records_after, 3);
        let kept = log.read_from(0, 100).unwrap();
        let values: Vec<&str> = kept.iter().filter_map(|r| r.value_text()).collect();
        assert_eq!(values, vec!["shipped", "paid", "keyless"]);
        // Offsets are preserved, next offset does not go backwards.
        assert_eq!(log.next_offset(), 6);
        let offset = log.append(&mut record("after")).unwrap();
        assert_eq!(offset, 6);
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn check_partition_bounds() {
        assert!(check_partition("orders", 0, 4).is_ok());
        assert!(check_partition("orders", 4, 4).is_err());
    }
}
