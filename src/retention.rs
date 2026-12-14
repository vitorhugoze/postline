//! Retention and compaction planning for postline partition logs.
//!
//! A partition log is a sequence of segment files. Each segment holds a
//! contiguous run of records, identified by the offset of its first record
//! (its base offset). The newest segment is the *active* segment: it is
//! still being appended to. Older segments are sealed and immutable.
//!
//! This module never touches the disk. It is pure planning logic: given
//! metadata about the segments that exist and a [`RetentionPolicy`], it
//! decides which segments may be deleted. Keeping the decision separate
//! from the deletion makes the policy easy to test, easy to dry-run, and
//! easy to explain to an operator ("these three segments, reclaiming
//! 1.2 GiB, because they are older than seven days").
//!
//! Two retention rules can be combined:
//!
//! * **Age** — delete segments whose newest record is older than a cutoff.
//!   Only a prefix of the log is ever removed this way: scanning from the
//!   oldest segment, deletion stops at the first segment that is still too
//!   new. Prefix-only deletion matters because offsets must stay
//!   contiguous from some starting point; punching a hole in the middle
//!   would break every consumer tracking its position by offset.
//! * **Size** — while the total size of the remaining segments exceeds a
//!   byte budget, delete the oldest deletable segment.
//!
//! Two safety rails override both rules: the active (last) segment is
//! never deleted, and deletion never reduces the log below
//! `min_segments_to_keep` segments.
//!
//! The second half of the module plans *compaction*: for topics where each
//! key represents a piece of state (the current price of a product, the
//! latest reading from a sensor), only the newest record per key needs to
//! survive. [`plan_compaction`] computes which offsets to keep and which
//! to drop, including the handling of tombstones — records that mark a key
//! as deleted and can themselves be dropped once they are old enough that
//! every consumer has surely seen them.

use std::collections::HashMap;

/// Metadata about one segment of a partition log.
///
/// Timestamps are milliseconds since the Unix epoch, matching the record
/// timestamps stored in the log. For an empty segment (created but not yet
/// written, which happens right after a roll), `next_offset` equals
/// `base_offset` and the timestamps are whatever the caller recorded at
/// creation time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentInfo {
    /// Offset of the first record in the segment; also its identity.
    pub base_offset: u64,
    /// Offset the next appended record would receive, i.e. one past the
    /// last record in the segment.
    pub next_offset: u64,
    /// Size of the segment file in bytes.
    pub size_bytes: u64,
    /// Timestamp of the oldest record in the segment.
    pub oldest_timestamp_ms: i64,
    /// Timestamp of the newest record in the segment. Retention by age is
    /// judged on this value: a segment is only expired once even its
    /// newest record is too old.
    pub newest_timestamp_ms: i64,
}

impl SegmentInfo {
    /// Creates segment metadata. `next_offset` is clamped to at least
    /// `base_offset` so a malformed range cannot underflow later.
    pub fn new(
        base_offset: u64,
        next_offset: u64,
        size_bytes: u64,
        oldest_timestamp_ms: i64,
        newest_timestamp_ms: i64,
    ) -> Self {
        SegmentInfo {
            base_offset,
            next_offset: next_offset.max(base_offset),
            size_bytes,
            oldest_timestamp_ms,
            newest_timestamp_ms,
        }
    }

    /// How many records the segment holds.
    pub fn record_count(&self) -> u64 {
        self.next_offset.saturating_sub(self.base_offset)
    }

    /// Whether the segment holds no records.
    pub fn is_empty(&self) -> bool {
        self.record_count() == 0
    }

    /// Age of the segment's newest record relative to `now_ms`, in
    /// milliseconds. Negative if the newest record is timestamped in the
    /// future (clock skew between producers happens; callers should treat
    /// a negative age as "brand new", never as expired).
    pub fn age_ms(&self, now_ms: i64) -> i64 {
        now_ms.saturating_sub(self.newest_timestamp_ms)
    }

    /// The span of time covered by the segment's records, in milliseconds.
    /// Zero or negative for empty or single-instant segments.
    pub fn time_span_ms(&self) -> i64 {
        self.newest_timestamp_ms
            .saturating_sub(self.oldest_timestamp_ms)
    }
}

/// How long data is kept before segments may be deleted.
///
/// Both limits are optional; a policy with neither limit keeps everything
/// forever. When both are set, a segment is deleted if either rule says
/// so (subject to the safety rails described in the module docs).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetentionPolicy {
    /// Delete segments whose newest record is older than this many
    /// milliseconds. `None` disables age-based deletion.
    pub max_age_ms: Option<i64>,
    /// Delete oldest segments while the total size exceeds this many
    /// bytes. `None` disables size-based deletion.
    pub max_total_bytes: Option<u64>,
    /// Never delete below this many remaining segments, whatever the
    /// rules say. The active segment is always protected on top of this.
    pub min_segments_to_keep: usize,
}

impl RetentionPolicy {
    /// A policy with no limits that keeps at least one segment: data is
    /// retained forever.
    pub fn new() -> Self {
        RetentionPolicy {
            max_age_ms: None,
            max_total_bytes: None,
            min_segments_to_keep: 1,
        }
    }

    /// A policy that deletes segments older than `ms` milliseconds.
    pub fn with_age_ms(ms: i64) -> Self {
        RetentionPolicy {
            max_age_ms: Some(ms),
            ..RetentionPolicy::new()
        }
    }

    /// A policy that keeps the log at or under `bytes` total size.
    pub fn with_bytes(bytes: u64) -> Self {
        RetentionPolicy {
            max_total_bytes: Some(bytes),
            ..RetentionPolicy::new()
        }
    }

    /// Builder-style setter for the age limit.
    pub fn age_ms(mut self, ms: i64) -> Self {
        self.max_age_ms = Some(ms);
        self
    }

    /// Builder-style setter for the size limit.
    pub fn total_bytes(mut self, bytes: u64) -> Self {
        self.max_total_bytes = Some(bytes);
        self
    }

    /// Builder-style setter for the minimum segment floor.
    pub fn min_keep(mut self, segments: usize) -> Self {
        self.min_segments_to_keep = segments;
        self
    }

    /// Whether this policy can ever delete anything.
    pub fn is_unbounded(&self) -> bool {
        self.max_age_ms.is_none() && self.max_total_bytes.is_none()
    }
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self::new()
    }
}

/// The outcome of planning a retention pass, with the numbers an operator
/// or a metrics exporter wants alongside the deletion list itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetentionReport {
    /// Base offsets of the segments to delete, oldest first.
    pub deleted_base_offsets: Vec<u64>,
    /// Total bytes those segments occupy.
    pub bytes_reclaimed: u64,
    /// Total records those segments hold.
    pub records_removed: u64,
    /// How many segments remain after deletion.
    pub remaining_segments: usize,
    /// Total bytes of the remaining segments.
    pub remaining_bytes: u64,
}

impl RetentionReport {
    /// Whether the plan deletes anything at all.
    pub fn deletes_anything(&self) -> bool {
        !self.deleted_base_offsets.is_empty()
    }
}

/// Sorts a copy of the segment list by base offset. Callers are expected
/// to pass segments oldest-first already, but sorting defensively is
/// cheap compared with deleting the wrong segment because a directory
/// listing came back in an odd order.
fn sorted_segments(segments: &[SegmentInfo]) -> Vec<SegmentInfo> {
    let mut sorted = segments.to_vec();
    sorted.sort_by_key(|segment| segment.base_offset);
    sorted
}

/// Core planning routine shared by [`segments_to_delete`] and
/// [`plan_retention`]. Returns indexes into the sorted segment list.
fn plan_deletion_indexes(
    sorted: &[SegmentInfo],
    policy: &RetentionPolicy,
    now_ms: i64,
) -> Vec<usize> {
    let total = sorted.len();
    if total <= 1 {
        // Zero segments: nothing to do. One segment: it is the active
        // segment and is never deleted.
        return Vec::new();
    }
    // How many segments may be deleted at most. The active segment (the
    // last one) is untouchable, and the floor keeps a minimum history.
    let keep_floor = policy.min_segments_to_keep.max(1);
    let max_deletable = total.saturating_sub(keep_floor).min(total - 1);
    if max_deletable == 0 {
        return Vec::new();
    }

    let mut delete_count = 0usize;

    // Age rule: walk from the oldest segment while each segment's newest
    // record is strictly older than the cutoff. Stop at the first segment
    // that is too new; everything after it stays, even if a later segment
    // somehow carries older timestamps (out-of-order producer clocks must
    // not punch holes in the log).
    if let Some(max_age_ms) = policy.max_age_ms {
        let cutoff = now_ms.saturating_sub(max_age_ms);
        while delete_count < max_deletable
            && sorted[delete_count].newest_timestamp_ms < cutoff
        {
            delete_count += 1;
        }
    }

    // Size rule: starting from whatever the age rule already claimed,
    // keep deleting the oldest remaining segment while the survivors
    // still exceed the byte budget. The budget is compared against the
    // size of segments that would remain, so the loop stops as soon as
    // the log fits — or when only protected segments are left, even if
    // they alone exceed the budget.
    if let Some(max_total_bytes) = policy.max_total_bytes {
        let mut remaining_bytes: u64 = sorted[delete_count..]
            .iter()
            .map(|segment| segment.size_bytes)
            .sum();
        while delete_count < max_deletable && remaining_bytes > max_total_bytes {
            remaining_bytes -= sorted[delete_count].size_bytes;
            delete_count += 1;
        }
    }

    (0..delete_count).collect()
}

/// Decides which segments to delete under `policy` at time `now_ms`.
///
/// Returns the base offsets of the segments to delete, oldest first. The
/// rules, in order:
///
/// 1. The last (active) segment is never deleted.
/// 2. Deletion never leaves fewer than `policy.min_segments_to_keep`
///    segments (and never fewer than one).
/// 3. Age rule: a prefix of segments whose newest record is older than
///    `now_ms - max_age_ms` is deleted, stopping at the first segment
///    that is too new.
/// 4. Size rule: while the remaining segments total more than
///    `max_total_bytes`, the oldest remaining deletable segment is
///    deleted too.
///
/// The input is expected to be sorted by base offset, but unsorted input
/// is sorted internally rather than trusted.
pub fn segments_to_delete(
    segments: &[SegmentInfo],
    policy: &RetentionPolicy,
    now_ms: i64,
) -> Vec<u64> {
    let sorted = sorted_segments(segments);
    plan_deletion_indexes(&sorted, policy, now_ms)
        .into_iter()
        .map(|index| sorted[index].base_offset)
        .collect()
}

/// Like [`segments_to_delete`], but returns a full [`RetentionReport`]
/// with bytes reclaimed, records removed, and what remains.
pub fn plan_retention(
    segments: &[SegmentInfo],
    policy: &RetentionPolicy,
    now_ms: i64,
) -> RetentionReport {
    let sorted = sorted_segments(segments);
    let indexes = plan_deletion_indexes(&sorted, policy, now_ms);
    let deleted: Vec<&SegmentInfo> = indexes.iter().map(|&i| &sorted[i]).collect();
    let bytes_reclaimed: u64 = deleted.iter().map(|s| s.size_bytes).sum();
    let records_removed: u64 = deleted.iter().map(|s| s.record_count()).sum();
    let remaining = &sorted[indexes.len()..];
    RetentionReport {
        deleted_base_offsets: deleted.iter().map(|s| s.base_offset).collect(),
        bytes_reclaimed,
        records_removed,
        remaining_segments: remaining.len(),
        remaining_bytes: remaining.iter().map(|s| s.size_bytes).sum(),
    }
}

/// Estimates the total log size after applying `policy` at `now_ms`,
/// without building the full report. Handy for capacity dashboards that
/// ask "what would this policy change do?" before committing to it.
pub fn estimate_bytes_after_retention(
    segments: &[SegmentInfo],
    policy: &RetentionPolicy,
    now_ms: i64,
) -> u64 {
    plan_retention(segments, policy, now_ms).remaining_bytes
}

/// One record considered by compaction planning.
///
/// The caller decides what counts as a tombstone (conventionally a record
/// with a key and an empty value) and marks it via `is_tombstone`; this
/// module only needs the key, offset, and timestamp to plan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionInput {
    /// The record's offset within its partition.
    pub offset: u64,
    /// The record key, if it has one. Keyless records are never compacted
    /// away, because there is no key whose newer value could replace them.
    pub key: Option<Vec<u8>>,
    /// When the record was written, in milliseconds since the epoch. Used
    /// only to decide whether an expired tombstone may be dropped.
    pub timestamp_ms: i64,
    /// Whether this record marks its key as deleted.
    pub is_tombstone: bool,
}

impl CompactionInput {
    /// A regular keyed record.
    pub fn keyed(offset: u64, key: Vec<u8>, timestamp_ms: i64) -> Self {
        CompactionInput {
            offset,
            key: Some(key),
            timestamp_ms,
            is_tombstone: false,
        }
    }

    /// A keyless record.
    pub fn keyless(offset: u64, timestamp_ms: i64) -> Self {
        CompactionInput {
            offset,
            key: None,
            timestamp_ms,
            is_tombstone: false,
        }
    }

    /// A tombstone record marking `key` as deleted.
    pub fn tombstone(offset: u64, key: Vec<u8>, timestamp_ms: i64) -> Self {
        CompactionInput {
            offset,
            key: Some(key),
            timestamp_ms,
            is_tombstone: true,
        }
    }
}

/// The result of compaction planning: which offsets survive and which are
/// dropped. Both lists are sorted ascending, so a rewriter can stream the
/// segment once and consult the plan in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionPlan {
    /// Offsets to keep, ascending.
    pub keep_offsets: Vec<u64>,
    /// Offsets to drop, ascending.
    pub drop_offsets: Vec<u64>,
    /// How many distinct keys were seen among keyed records.
    pub keys_seen: usize,
    /// How many tombstones were dropped because they outlived the
    /// tombstone retention window. These offsets also appear in
    /// `drop_offsets`.
    pub tombstones_dropped: usize,
}

impl CompactionPlan {
    /// Whether the plan drops anything.
    pub fn drops_anything(&self) -> bool {
        !self.drop_offsets.is_empty()
    }

    /// How many records survive compaction.
    pub fn kept_count(&self) -> usize {
        self.keep_offsets.len()
    }
}

/// Plans a compaction pass over `records`.
///
/// Rules:
///
/// * Keyless records are always kept.
/// * For each key, only the record with the highest offset is kept; every
///   earlier record for that key is dropped, whether or not it was a
///   tombstone.
/// * If the surviving record for a key is a tombstone, it is kept unless
///   `tombstone_retention_ms` is `Some(window)` and the tombstone is
///   older than the window (`now_ms - timestamp_ms > window`), in which
///   case it is dropped and counted in `tombstones_dropped`. Keeping a
///   tombstone for a while matters: a consumer that has not yet read up
///   to the deletion must still learn that the key is gone, rather than
///   resurrecting it from an older value that compaction kept elsewhere.
///   With `None`, tombstones are kept forever.
///
/// The input does not need to be sorted by offset; "latest" is decided by
/// offset value, not by position in the slice. If two records share an
/// offset (which a well-formed log never produces), the later one in the
/// slice wins for its key and the other is dropped.
pub fn plan_compaction(
    records: &[CompactionInput],
    tombstone_retention_ms: Option<i64>,
    now_ms: i64,
) -> CompactionPlan {
    // First pass: find the index of the latest record for each key.
    let mut latest_by_key: HashMap<&[u8], usize> = HashMap::new();
    for (index, record) in records.iter().enumerate() {
        if let Some(key) = &record.key {
            let replace = match latest_by_key.get(key.as_slice()) {
                Some(&current) => record.offset >= records[current].offset,
                None => true,
            };
            if replace {
                latest_by_key.insert(key.as_slice(), index);
            }
        }
    }
    let keys_seen = latest_by_key.len();

    // Second pass: classify every record.
    let mut keep_offsets = Vec::new();
    let mut drop_offsets = Vec::new();
    let mut tombstones_dropped = 0usize;
    for (index, record) in records.iter().enumerate() {
        let keep = match &record.key {
            None => true,
            Some(key) => {
                let is_latest = latest_by_key.get(key.as_slice()) == Some(&index);
                if !is_latest {
                    false
                } else if record.is_tombstone {
                    match tombstone_retention_ms {
                        Some(window) => {
                            let expired =
                                now_ms.saturating_sub(record.timestamp_ms) > window;
                            if expired {
                                tombstones_dropped += 1;
                            }
                            !expired
                        }
                        None => true,
                    }
                } else {
                    true
                }
            }
        };
        if keep {
            keep_offsets.push(record.offset);
        } else {
            drop_offsets.push(record.offset);
        }
    }

    keep_offsets.sort_unstable();
    drop_offsets.sort_unstable();
    CompactionPlan {
        keep_offsets,
        drop_offsets,
        keys_seen,
        tombstones_dropped,
    }
}

/// Fraction of records a compaction plan drops, between 0.0 and 1.0.
///
/// `total_records` is the number of records the plan was computed from.
/// Returns 0.0 when `total_records` is zero, since there is nothing to
/// save. A ratio near 1.0 means the log is mostly overwritten history; a
/// ratio near 0.0 means compaction would rewrite segments for almost no
/// benefit and can be deferred.
pub fn compaction_savings_ratio(plan: &CompactionPlan, total_records: usize) -> f64 {
    if total_records == 0 {
        return 0.0;
    }
    plan.drop_offsets.len() as f64 / total_records as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: i64 = 1_000;
    const MINUTE: i64 = 60 * SECOND;
    const HOUR: i64 = 60 * MINUTE;
    const DAY: i64 = 24 * HOUR;

    /// Builds a segment with `records` records starting at `base`, each
    /// record notionally 100 bytes, newest record at `newest_ms`.
    fn segment(base: u64, records: u64, newest_ms: i64) -> SegmentInfo {
        SegmentInfo {
            base_offset: base,
            next_offset: base + records,
            size_bytes: records * 100,
            oldest_timestamp_ms: newest_ms - MINUTE,
            newest_timestamp_ms: newest_ms,
        }
    }

    /// Five segments of ten records each; newest timestamps one hour
    /// apart, the active segment fresh at `now`.
    fn hourly_log(now: i64) -> Vec<SegmentInfo> {
        (0..5)
            .map(|i| segment(i * 10, 10, now - (4 - i as i64) * HOUR))
            .collect()
    }

    #[test]
    fn segment_record_count_and_emptiness() {
        let full = segment(100, 25, 5_000);
        assert_eq!(full.record_count(), 25);
        assert!(!full.is_empty());
        let empty = SegmentInfo::new(125, 125, 0, 5_000, 5_000);
        assert_eq!(empty.record_count(), 0);
        assert!(empty.is_empty());
        // A malformed range is clamped instead of underflowing.
        let clamped = SegmentInfo::new(50, 40, 0, 0, 0);
        assert_eq!(clamped.record_count(), 0);
    }

    #[test]
    fn segment_age_and_span() {
        let seg = SegmentInfo::new(0, 10, 1_000, 1_000, 4_000);
        assert_eq!(seg.age_ms(10_000), 6_000);
        assert_eq!(seg.time_span_ms(), 3_000);
        // Future timestamps (producer clock skew) give negative age.
        assert_eq!(seg.age_ms(2_000), -2_000);
    }

    #[test]
    fn default_policy_keeps_everything() {
        let now = 100 * DAY;
        let log = hourly_log(now);
        let policy = RetentionPolicy::default();
        assert!(policy.is_unbounded());
        assert_eq!(policy.min_segments_to_keep, 1);
        assert!(segments_to_delete(&log, &policy, now).is_empty());
    }

    #[test]
    fn age_rule_deletes_expired_prefix() {
        let now = 100 * DAY;
        let log = hourly_log(now);
        // Keep the last two and a half hours: segments whose newest
        // record is 4h and 3h old expire; the 2h-old one stays.
        let policy = RetentionPolicy::with_age_ms(2 * HOUR + 30 * MINUTE);
        assert_eq!(segments_to_delete(&log, &policy, now), vec![0, 10]);
    }

    #[test]
    fn age_rule_stops_at_first_too_new_segment() {
        let now = 100 * DAY;
        // Middle segment carries a fresh timestamp (a producer with a
        // fast clock wrote into it). The segment after it looks ancient,
        // but the prefix rule must stop and keep both.
        let log = vec![
            segment(0, 10, now - 10 * DAY),
            segment(10, 10, now - MINUTE),
            segment(20, 10, now - 10 * DAY),
            segment(30, 10, now),
        ];
        let policy = RetentionPolicy::with_age_ms(DAY);
        assert_eq!(segments_to_delete(&log, &policy, now), vec![0]);
    }

    #[test]
    fn age_boundary_is_strict() {
        let now = 100 * DAY;
        // Newest record exactly at the cutoff is not yet expired.
        let log = vec![segment(0, 10, now - DAY), segment(10, 10, now)];
        let policy = RetentionPolicy::with_age_ms(DAY);
        assert!(segments_to_delete(&log, &policy, now).is_empty());
        // One millisecond older and it expires.
        let log = vec![segment(0, 10, now - DAY - 1), segment(10, 10, now)];
        assert_eq!(segments_to_delete(&log, &policy, now), vec![0]);
    }

    #[test]
    fn active_segment_is_never_deleted() {
        let now = 100 * DAY;
        // Every segment, including the active one, is ancient and the log
        // is far over the size budget. The active segment still stays.
        let log = vec![
            segment(0, 10, now - 30 * DAY),
            segment(10, 10, now - 29 * DAY),
            segment(20, 10, now - 28 * DAY),
        ];
        let policy = RetentionPolicy::with_age_ms(DAY).total_bytes(1);
        assert_eq!(segments_to_delete(&log, &policy, now), vec![0, 10]);
    }

    #[test]
    fn single_segment_log_deletes_nothing() {
        let now = 100 * DAY;
        let log = vec![segment(0, 10, now - 365 * DAY)];
        let policy = RetentionPolicy::with_age_ms(SECOND).total_bytes(0);
        assert!(segments_to_delete(&log, &policy, now).is_empty());
    }

    #[test]
    fn empty_log_deletes_nothing() {
        let policy = RetentionPolicy::with_age_ms(0).total_bytes(0);
        assert!(segments_to_delete(&[], &policy, 123_456).is_empty());
        let report = plan_retention(&[], &policy, 123_456);
        assert_eq!(report.remaining_segments, 0);
        assert_eq!(report.remaining_bytes, 0);
        assert!(!report.deletes_anything());
    }

    #[test]
    fn min_segments_to_keep_is_a_floor() {
        let now = 100 * DAY;
        let log = hourly_log(now);
        // Everything is expired by age, but three segments must remain.
        let policy = RetentionPolicy::with_age_ms(MINUTE).min_keep(3);
        assert_eq!(segments_to_delete(&log, &policy, now), vec![0, 10]);
    }

    #[test]
    fn min_keep_larger_than_log_deletes_nothing() {
        let now = 100 * DAY;
        let log = hourly_log(now);
        let policy = RetentionPolicy::with_age_ms(0).min_keep(50);
        assert!(segments_to_delete(&log, &policy, now).is_empty());
    }

    #[test]
    fn size_rule_deletes_oldest_until_within_budget() {
        let now = 100 * DAY;
        let log = hourly_log(now); // 5 segments x 1000 bytes.
        // Budget fits exactly three segments.
        let policy = RetentionPolicy::with_bytes(3_000);
        assert_eq!(segments_to_delete(&log, &policy, now), vec![0, 10]);
        // Budget already satisfied: nothing to delete.
        let policy = RetentionPolicy::with_bytes(5_000);
        assert!(segments_to_delete(&log, &policy, now).is_empty());
        // Budget smaller than the active segment alone: delete everything
        // deletable and accept being over budget.
        let policy = RetentionPolicy::with_bytes(10);
        assert_eq!(
            segments_to_delete(&log, &policy, now),
            vec![0, 10, 20, 30]
        );
    }

    #[test]
    fn combined_age_and_size_rules_union() {
        let now = 100 * DAY;
        let log = hourly_log(now);
        // Age alone would delete the first segment (4h old, limit 3.5h);
        // size alone would delete two (budget 3000 of 5000). Combined,
        // the union is two segments, still oldest-first.
        let policy = RetentionPolicy::with_age_ms(3 * HOUR + 30 * MINUTE)
            .total_bytes(3_000);
        assert_eq!(segments_to_delete(&log, &policy, now), vec![0, 10]);
        // Age more aggressive than size: age wins the extra segment.
        let policy = RetentionPolicy::with_age_ms(HOUR).total_bytes(4_500);
        assert_eq!(segments_to_delete(&log, &policy, now), vec![0, 10, 20]);
    }

    #[test]
    fn unsorted_input_is_sorted_internally() {
        let now = 100 * DAY;
        let mut log = hourly_log(now);
        log.reverse();
        log.swap(0, 2);
        let policy = RetentionPolicy::with_age_ms(2 * HOUR + 30 * MINUTE);
        assert_eq!(segments_to_delete(&log, &policy, now), vec![0, 10]);
    }

    #[test]
    fn report_numbers_add_up() {
        let now = 100 * DAY;
        let log = hourly_log(now);
        let policy = RetentionPolicy::with_bytes(3_000);
        let report = plan_retention(&log, &policy, now);
        assert_eq!(report.deleted_base_offsets, vec![0, 10]);
        assert_eq!(report.bytes_reclaimed, 2_000);
        assert_eq!(report.records_removed, 20);
        assert_eq!(report.remaining_segments, 3);
        assert_eq!(report.remaining_bytes, 3_000);
        assert!(report.deletes_anything());
        assert_eq!(estimate_bytes_after_retention(&log, &policy, now), 3_000);
    }

    #[test]
    fn report_when_nothing_deleted() {
        let now = 100 * DAY;
        let log = hourly_log(now);
        let report = plan_retention(&log, &RetentionPolicy::new(), now);
        assert!(report.deleted_base_offsets.is_empty());
        assert_eq!(report.bytes_reclaimed, 0);
        assert_eq!(report.records_removed, 0);
        assert_eq!(report.remaining_segments, 5);
        assert_eq!(report.remaining_bytes, 5_000);
    }

    #[test]
    fn policy_builders_compose() {
        let policy = RetentionPolicy::new()
            .age_ms(DAY)
            .total_bytes(1_000_000)
            .min_keep(2);
        assert_eq!(policy.max_age_ms, Some(DAY));
        assert_eq!(policy.max_total_bytes, Some(1_000_000));
        assert_eq!(policy.min_segments_to_keep, 2);
        assert!(!policy.is_unbounded());
    }

    fn keyed(offset: u64, key: &str, timestamp_ms: i64) -> CompactionInput {
        CompactionInput::keyed(offset, key.as_bytes().to_vec(), timestamp_ms)
    }

    #[test]
    fn compaction_keeps_latest_per_key() {
        let records = vec![
            keyed(0, "order-42", 1_000),
            keyed(1, "customer-7", 1_100),
            keyed(2, "order-42", 1_200),
            keyed(3, "order-42", 1_300),
            keyed(4, "customer-7", 1_400),
        ];
        let plan = plan_compaction(&records, None, 2_000);
        assert_eq!(plan.keep_offsets, vec![3, 4]);
        assert_eq!(plan.drop_offsets, vec![0, 1, 2]);
        assert_eq!(plan.keys_seen, 2);
        assert_eq!(plan.tombstones_dropped, 0);
        assert!(plan.drops_anything());
        assert_eq!(plan.kept_count(), 2);
    }

    #[test]
    fn compaction_keeps_keyless_records() {
        let records = vec![
            CompactionInput::keyless(0, 1_000),
            keyed(1, "order-42", 1_100),
            CompactionInput::keyless(2, 1_200),
            keyed(3, "order-42", 1_300),
        ];
        let plan = plan_compaction(&records, None, 2_000);
        assert_eq!(plan.keep_offsets, vec![0, 2, 3]);
        assert_eq!(plan.drop_offsets, vec![1]);
        assert_eq!(plan.keys_seen, 1);
    }

    #[test]
    fn compaction_of_empty_input() {
        let plan = plan_compaction(&[], Some(DAY), 10_000);
        assert!(plan.keep_offsets.is_empty());
        assert!(plan.drop_offsets.is_empty());
        assert_eq!(plan.keys_seen, 0);
        assert!(!plan.drops_anything());
    }

    #[test]
    fn compaction_unique_keys_drops_nothing() {
        let records = vec![
            keyed(0, "order-1", 1_000),
            keyed(1, "order-2", 1_100),
            keyed(2, "order-3", 1_200),
        ];
        let plan = plan_compaction(&records, Some(DAY), 2_000);
        assert_eq!(plan.keep_offsets, vec![0, 1, 2]);
        assert!(plan.drop_offsets.is_empty());
        assert_eq!(compaction_savings_ratio(&plan, records.len()), 0.0);
    }

    #[test]
    fn compaction_input_order_does_not_matter() {
        // Latest is decided by offset, not slice position.
        let records = vec![
            keyed(5, "order-42", 1_500),
            keyed(1, "order-42", 1_100),
            keyed(3, "order-42", 1_300),
        ];
        let plan = plan_compaction(&records, None, 2_000);
        assert_eq!(plan.keep_offsets, vec![5]);
        assert_eq!(plan.drop_offsets, vec![1, 3]);
    }

    #[test]
    fn fresh_tombstone_is_kept() {
        let now = 100 * DAY;
        let records = vec![
            keyed(0, "order-42", now - 2 * DAY),
            CompactionInput::tombstone(1, b"order-42".to_vec(), now - HOUR),
        ];
        // Tombstone is one hour old, window is one day: keep it so slow
        // consumers still learn the key was deleted.
        let plan = plan_compaction(&records, Some(DAY), now);
        assert_eq!(plan.keep_offsets, vec![1]);
        assert_eq!(plan.drop_offsets, vec![0]);
        assert_eq!(plan.tombstones_dropped, 0);
    }

    #[test]
    fn expired_tombstone_is_dropped() {
        let now = 100 * DAY;
        let records = vec![
            keyed(0, "order-42", now - 10 * DAY),
            CompactionInput::tombstone(1, b"order-42".to_vec(), now - 5 * DAY),
            keyed(2, "customer-7", now - HOUR),
        ];
        let plan = plan_compaction(&records, Some(DAY), now);
        assert_eq!(plan.keep_offsets, vec![2]);
        assert_eq!(plan.drop_offsets, vec![0, 1]);
        assert_eq!(plan.tombstones_dropped, 1);
        assert_eq!(plan.keys_seen, 2);
    }

    #[test]
    fn tombstone_kept_forever_without_retention_window() {
        let now = 100 * DAY;
        let records = vec![CompactionInput::tombstone(
            0,
            b"order-42".to_vec(),
            now - 90 * DAY,
        )];
        let plan = plan_compaction(&records, None, now);
        assert_eq!(plan.keep_offsets, vec![0]);
        assert_eq!(plan.tombstones_dropped, 0);
    }

    #[test]
    fn superseded_tombstone_is_not_counted_as_expired() {
        let now = 100 * DAY;
        // The key was deleted long ago, then recreated. The old tombstone
        // drops as an ordinary superseded record, not as an expired one.
        let records = vec![
            CompactionInput::tombstone(0, b"order-42".to_vec(), now - 30 * DAY),
            keyed(1, "order-42", now - HOUR),
        ];
        let plan = plan_compaction(&records, Some(DAY), now);
        assert_eq!(plan.keep_offsets, vec![1]);
        assert_eq!(plan.drop_offsets, vec![0]);
        assert_eq!(plan.tombstones_dropped, 0);
    }

    #[test]
    fn tombstone_at_exact_window_boundary_is_kept() {
        let now = 100 * DAY;
        let records = vec![CompactionInput::tombstone(
            0,
            b"order-42".to_vec(),
            now - DAY,
        )];
        // Age equals the window exactly; expiry requires strictly older.
        let plan = plan_compaction(&records, Some(DAY), now);
        assert_eq!(plan.keep_offsets, vec![0]);
        assert_eq!(plan.tombstones_dropped, 0);
    }

    #[test]
    fn savings_ratio_math() {
        let records = vec![
            keyed(0, "order-42", 1_000),
            keyed(1, "order-42", 1_100),
            keyed(2, "order-42", 1_200),
            keyed(3, "customer-7", 1_300),
        ];
        let plan = plan_compaction(&records, None, 2_000);
        // Two of four records dropped.
        assert_eq!(compaction_savings_ratio(&plan, records.len()), 0.5);
        assert_eq!(compaction_savings_ratio(&plan, 0), 0.0);
    }

    #[test]
    fn compaction_large_key_space() {
        // 100 keys, each written 10 times: only the last write survives.
        let mut records = Vec::new();
        let mut offset = 0u64;
        for round in 0..10 {
            for key_index in 0..100 {
                records.push(keyed(
                    offset,
                    &format!("item-{key_index}"),
                    1_000 + round,
                ));
                offset += 1;
            }
        }
        let plan = plan_compaction(&records, None, 5_000);
        assert_eq!(plan.keys_seen, 100);
        assert_eq!(plan.keep_offsets.len(), 100);
        assert_eq!(plan.drop_offsets.len(), 900);
        // Survivors are exactly the final round, offsets 900..1000.
        assert_eq!(plan.keep_offsets.first(), Some(&900));
        assert_eq!(plan.keep_offsets.last(), Some(&999));
        let ratio = compaction_savings_ratio(&plan, records.len());
        assert!((ratio - 0.9).abs() < 1e-9);
    }
}
