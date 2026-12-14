//! Consumer groups: membership, partition assignment, and committed
//! offsets for the postline messaging system.
//!
//! A consumer group is a set of members that share the work of reading
//! one or more topics. Each topic is split into partitions, and every
//! partition is handed to exactly one member at a time so the group as a
//! whole reads each message once while still spreading load. When
//! membership changes, the assignment is recomputed deterministically:
//! the same members and the same partitions always produce the same
//! split, no matter what order members joined in.
//!
//! The group also remembers, per topic partition, the offset it has
//! finished processing. Committed offsets only move forward, so a member
//! that restarts resumes where the group left off instead of replaying
//! or skipping messages. [`OffsetStore`] persists those offsets for many
//! groups in one plain text file, written atomically so a crash mid-save
//! cannot leave a half-written file behind.
//!
//! Time is supplied by the caller as millisecond timestamps; nothing in
//! this module reads a clock. Members prove they are alive by sending
//! heartbeats, and members that stay silent past a session timeout can
//! be evicted so their partitions move to someone else.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// One topic partition: a topic name paired with a partition index.
pub type TopicPartition = (String, u32);

/// A single member of a consumer group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupMember {
    /// Stable label identifying this member within its group.
    pub member_id: String,
    /// Topics this member is willing to read.
    pub topics: Vec<String>,
    /// When the member first joined, in milliseconds.
    pub joined_ms: i64,
    /// When the member most recently proved it was alive.
    pub last_heartbeat_ms: i64,
}

impl GroupMember {
    /// Creates a member whose join time and first heartbeat are `now_ms`.
    ///
    /// Duplicate topic names are removed and the list is sorted, so two
    /// members describing the same subscription compare equal regardless
    /// of the order they listed topics in.
    pub fn new(member_id: impl Into<String>, topics: Vec<String>, now_ms: i64) -> Self {
        let mut topics = topics;
        topics.sort();
        topics.dedup();
        GroupMember {
            member_id: member_id.into(),
            topics,
            joined_ms: now_ms,
            last_heartbeat_ms: now_ms,
        }
    }

    /// Returns true when this member reads `topic`.
    pub fn subscribes_to(&self, topic: &str) -> bool {
        self.topics.iter().any(|name| name == topic)
    }

    /// Milliseconds since the most recent heartbeat, as of `now_ms`.
    pub fn silence_ms(&self, now_ms: i64) -> i64 {
        now_ms.saturating_sub(self.last_heartbeat_ms)
    }

    /// Returns true when the member has been silent for longer than
    /// `session_timeout_ms`. Silence exactly equal to the timeout is
    /// still considered alive; the member must exceed it.
    pub fn is_expired(&self, now_ms: i64, session_timeout_ms: i64) -> bool {
        self.silence_ms(now_ms) > session_timeout_ms
    }
}

impl fmt::Display for GroupMember {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} reading [{}]",
            self.member_id,
            self.topics.join(", ")
        )
    }
}

/// A named set of members sharing topic partitions and committed offsets.
///
/// The group carries a generation counter that increments whenever
/// membership actually changes. Callers can compare generations to tell
/// whether an assignment they computed earlier is still current.
#[derive(Clone, Debug)]
pub struct ConsumerGroup {
    pub group_id: String,
    members: BTreeMap<String, GroupMember>,
    committed: BTreeMap<TopicPartition, u64>,
    generation: u64,
}

impl ConsumerGroup {
    pub fn new(group_id: impl Into<String>) -> Self {
        ConsumerGroup {
            group_id: group_id.into(),
            members: BTreeMap::new(),
            committed: BTreeMap::new(),
            generation: 0,
        }
    }

    pub fn group_id(&self) -> &str {
        &self.group_id
    }

    /// Membership generation: starts at 0 and increments on every join,
    /// leave, or eviction that actually changes the member set or a
    /// member subscription. Heartbeats do not affect it.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Adds `member` to the group, or refreshes an existing member.
    ///
    /// Returns true when the member is new or its subscription changed,
    /// which is exactly when the assignment needs recomputing (and when
    /// the generation increments). A rejoin with the same subscription
    /// only refreshes the heartbeat, preserves the original join time,
    /// and returns false.
    pub fn join(&mut self, member: GroupMember) -> bool {
        match self.members.get_mut(&member.member_id) {
            Some(existing) => {
                let changed = existing.topics != member.topics;
                existing.last_heartbeat_ms =
                    existing.last_heartbeat_ms.max(member.last_heartbeat_ms);
                if changed {
                    existing.topics = member.topics;
                    self.generation = self.generation.saturating_add(1);
                }
                changed
            }
            None => {
                self.members.insert(member.member_id.clone(), member);
                self.generation = self.generation.saturating_add(1);
                true
            }
        }
    }

    /// Removes `member_id` from the group. Returns true when a member
    /// was actually removed; committed offsets are kept either way.
    pub fn leave(&mut self, member_id: &str) -> bool {
        if self.members.remove(member_id).is_some() {
            self.generation = self.generation.saturating_add(1);
            true
        } else {
            false
        }
    }

    /// Records a heartbeat from `member_id` at `now_ms`.
    ///
    /// Returns false for an unknown member, which usually means the
    /// member was evicted and should rejoin. A heartbeat stamped earlier
    /// than the stored one never moves the clock backwards.
    pub fn heartbeat(&mut self, member_id: &str, now_ms: i64) -> bool {
        match self.members.get_mut(member_id) {
            Some(member) => {
                if now_ms > member.last_heartbeat_ms {
                    member.last_heartbeat_ms = now_ms;
                }
                true
            }
            None => false,
        }
    }

    pub fn member_count(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// All members, sorted by member id.
    pub fn members(&self) -> Vec<&GroupMember> {
        self.members.values().collect()
    }

    /// Member ids, sorted.
    pub fn member_ids(&self) -> Vec<String> {
        self.members.keys().cloned().collect()
    }

    pub fn is_member(&self, member_id: &str) -> bool {
        self.members.contains_key(member_id)
    }

    /// Looks up one member by id.
    pub fn member(&self, member_id: &str) -> Option<&GroupMember> {
        self.members.get(member_id)
    }

    /// Every topic at least one member subscribes to, sorted.
    pub fn subscribed_topics(&self) -> Vec<String> {
        let mut topics = BTreeSet::new();
        for member in self.members.values() {
            for topic in &member.topics {
                topics.insert(topic.clone());
            }
        }
        topics.into_iter().collect()
    }

    /// Ids of members silent for longer than `session_timeout_ms`,
    /// sorted by member id. This only reports; use
    /// [`ConsumerGroup::evict_expired`] to remove them.
    pub fn expired_members(&self, now_ms: i64, session_timeout_ms: i64) -> Vec<String> {
        self.members
            .values()
            .filter(|member| member.is_expired(now_ms, session_timeout_ms))
            .map(|member| member.member_id.clone())
            .collect()
    }

    /// Removes every expired member and returns their ids, sorted.
    /// The generation increments once per eviction round that removed
    /// at least one member, not once per member.
    pub fn evict_expired(&mut self, now_ms: i64, session_timeout_ms: i64) -> Vec<String> {
        let expired = self.expired_members(now_ms, session_timeout_ms);
        if !expired.is_empty() {
            for member_id in &expired {
                self.members.remove(member_id);
            }
            self.generation = self.generation.saturating_add(1);
        }
        expired
    }

    /// Computes a deterministic, balanced assignment of partitions.
    ///
    /// Members are considered in id order and partitions in sorted
    /// order. Each partition goes to the next member, in round-robin
    /// fashion, among those subscribed to its topic; a separate
    /// rotation per topic keeps counts even within every topic, so two
    /// members sharing four partitions of one topic receive two each.
    /// Every member appears in the result, even with an empty list.
    /// Partitions whose topic nobody subscribes to are left unassigned
    /// and appear nowhere in the result. Duplicate partitions in the
    /// input are assigned only once.
    pub fn assignment(
        &self,
        topic_partitions: &[TopicPartition],
    ) -> BTreeMap<String, Vec<TopicPartition>> {
        let mut result: BTreeMap<String, Vec<TopicPartition>> = self
            .members
            .keys()
            .map(|member_id| (member_id.clone(), Vec::new()))
            .collect();
        if self.members.is_empty() {
            return result;
        }
        // Eligible members per topic, in id order (map iteration order).
        let mut eligible: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for member in self.members.values() {
            for topic in &member.topics {
                eligible
                    .entry(topic.as_str())
                    .or_default()
                    .push(member.member_id.as_str());
            }
        }
        let mut sorted: Vec<TopicPartition> = topic_partitions.to_vec();
        sorted.sort();
        sorted.dedup();
        // Round-robin cursor per topic, so topics rotate independently.
        let mut cursors: BTreeMap<String, usize> = BTreeMap::new();
        for partition in sorted {
            let candidates = match eligible.get(partition.0.as_str()) {
                Some(list) if !list.is_empty() => list,
                _ => continue,
            };
            let cursor = cursors.entry(partition.0.clone()).or_insert(0);
            let chosen = candidates[*cursor % candidates.len()];
            *cursor = cursor.wrapping_add(1);
            if let Some(list) = result.get_mut(chosen) {
                list.push(partition);
            }
        }
        result
    }

    /// The partitions assigned to one member, or an empty list when the
    /// member is unknown or received nothing.
    pub fn assignment_for(
        &self,
        member_id: &str,
        topic_partitions: &[TopicPartition],
    ) -> Vec<TopicPartition> {
        self.assignment(topic_partitions)
            .remove(member_id)
            .unwrap_or_default()
    }

    /// Records that the group has finished processing up to `offset`
    /// (exclusive, by the usual convention) in one partition.
    ///
    /// Commits are monotonic: committing a smaller offset than the one
    /// already stored is ignored, so a slow member finishing old work
    /// cannot rewind the group.
    pub fn commit_offset(&mut self, topic: &str, partition: u32, offset: u64) {
        let entry = self
            .committed
            .entry((topic.to_string(), partition))
            .or_insert(offset);
        if offset > *entry {
            *entry = offset;
        }
    }

    /// The committed offset for one partition, if any commit exists.
    pub fn committed_offset(&self, topic: &str, partition: u32) -> Option<u64> {
        self.committed
            .get(&(topic.to_string(), partition))
            .copied()
    }

    /// Every committed offset as `(topic, partition, offset)` rows,
    /// sorted by topic then partition.
    pub fn committed_offsets(&self) -> Vec<(String, u32, u64)> {
        self.committed
            .iter()
            .map(|((topic, partition), offset)| (topic.clone(), *partition, *offset))
            .collect()
    }

    /// How many messages remain unread in one partition: the distance
    /// from the committed offset to `high_watermark` (the offset the
    /// next produced message will receive). With no commit, everything
    /// up to the watermark counts as lag. Never underflows when a
    /// commit sits beyond the watermark, which can happen after data
    /// retention trims a partition.
    pub fn lag(&self, topic: &str, partition: u32, high_watermark: u64) -> u64 {
        match self.committed_offset(topic, partition) {
            Some(committed) => high_watermark.saturating_sub(committed),
            None => high_watermark,
        }
    }

    /// Summed lag across the given `(topic, partition, high_watermark)`
    /// rows. Duplicate rows are counted as given.
    pub fn total_lag(&self, high_watermarks: &[(String, u32, u64)]) -> u64 {
        high_watermarks
            .iter()
            .map(|(topic, partition, watermark)| self.lag(topic, *partition, *watermark))
            .fold(0u64, |sum, lag| sum.saturating_add(lag))
    }

    /// Forgets every committed offset. Membership is untouched. This is
    /// an administrative reset; normal progress never moves backwards.
    pub fn clear_offsets(&mut self) {
        self.committed.clear();
    }

    /// A one-line summary for logs and status output.
    pub fn summary(&self) -> String {
        format!(
            "group {} generation {} members {} committed partitions {}",
            self.group_id,
            self.generation,
            self.members.len(),
            self.committed.len()
        )
    }
}

impl fmt::Display for ConsumerGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.summary())
    }
}

/// Persists committed offsets for many groups in a single text file.
///
/// Each line holds one offset as four tab-separated fields:
///
/// ```text
/// group_id <TAB> topic <TAB> partition <TAB> offset
/// ```
///
/// Saving writes a temporary file in the same directory and renames it
/// over the target, so readers always see either the old file or the
/// new one, never a mixture. Loading skips malformed lines instead of
/// failing, which keeps one damaged line from discarding every offset.
#[derive(Clone, Debug)]
pub struct OffsetStore {
    path: PathBuf,
}

impl OffsetStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        OffsetStore { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Loads every stored offset, keyed by `(group_id, topic, partition)`.
    ///
    /// A missing file yields an empty map rather than an error, since a
    /// fresh deployment has simply committed nothing yet. Lines that do
    /// not parse are skipped; when a key repeats, the largest offset
    /// wins, matching the monotonic commit rule.
    pub fn load(&self) -> io::Result<BTreeMap<(String, String, u32), u64>> {
        let text = match fs::read_to_string(&self.path) {
            Ok(text) => text,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(BTreeMap::new());
            }
            Err(error) => return Err(error),
        };
        Ok(parse_offsets(&text))
    }

    /// Replaces the stored offsets with `offsets`, atomically.
    ///
    /// Parent directories are created as needed. The temporary file
    /// lives beside the target so the final rename stays on one
    /// filesystem, and it is removed again if writing fails.
    pub fn save(&self, offsets: &BTreeMap<(String, String, u32), u64>) -> io::Result<()> {
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let mut text = String::new();
        for ((group_id, topic, partition), offset) in offsets {
            text.push_str(&format!(
                "{}\t{}\t{}\t{}\n",
                group_id, topic, partition, offset
            ));
        }
        let temp_path = self.temp_path();
        let write_result = (|| -> io::Result<()> {
            let mut file = fs::File::create(&temp_path)?;
            file.write_all(text.as_bytes())?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temp_path, &self.path)
        })();
        if write_result.is_err() {
            let _ = fs::remove_file(&temp_path);
        }
        write_result
    }

    /// Stored offsets for one group as `(topic, partition, offset)`
    /// rows, sorted by topic then partition.
    pub fn load_group(&self, group_id: &str) -> io::Result<Vec<(String, u32, u64)>> {
        let all = self.load()?;
        let rows = all
            .into_iter()
            .filter(|((group, _, _), _)| group == group_id)
            .map(|((_, topic, partition), offset)| (topic, partition, offset))
            .collect();
        Ok(rows)
    }

    /// Merges a group's committed offsets into the stored map.
    ///
    /// Merging is monotonic per key: a stored offset larger than the
    /// group's value is kept, so saving a stale group cannot rewind
    /// progress recorded by another writer. Other groups' rows are
    /// preserved untouched.
    pub fn save_group(&self, group: &ConsumerGroup) -> io::Result<()> {
        let mut all = self.load()?;
        for (topic, partition, offset) in group.committed_offsets() {
            let key = (group.group_id().to_string(), topic, partition);
            let entry = all.entry(key).or_insert(offset);
            if offset > *entry {
                *entry = offset;
            }
        }
        self.save(&all)
    }

    /// Loads the stored offsets for `group` and commits them into it.
    ///
    /// Returns how many offset rows were applied. Because commits are
    /// monotonic, applying onto a group that is already ahead is safe.
    pub fn apply_to_group(&self, group: &mut ConsumerGroup) -> io::Result<usize> {
        let rows = self.load_group(group.group_id())?;
        let count = rows.len();
        for (topic, partition, offset) in rows {
            group.commit_offset(&topic, partition, offset);
        }
        Ok(count)
    }

    /// Path of the scratch file used during [`OffsetStore::save`].
    fn temp_path(&self) -> PathBuf {
        let file_name = self
            .path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| "offsets".to_string());
        let temp_name = format!(".{}.tmp", file_name);
        match self.path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.join(temp_name),
            _ => PathBuf::from(temp_name),
        }
    }
}

/// Parses offset file contents, skipping anything malformed.
///
/// Blank lines and lines starting with `#` are ignored, so the file can
/// carry comments. A valid line has exactly four tab-separated fields
/// with a numeric partition and offset and non-empty names.
fn parse_offsets(text: &str) -> BTreeMap<(String, String, u32), u64> {
    let mut offsets: BTreeMap<(String, String, u32), u64> = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim_end_matches('\r');
        if line.trim().is_empty() || line.starts_with('#') {
            continue;
        }
        let fields: Vec<&str> = line.split('\t').collect();
        if fields.len() != 4 {
            continue;
        }
        let (group_id, topic) = (fields[0], fields[1]);
        if group_id.is_empty() || topic.is_empty() {
            continue;
        }
        let partition: u32 = match fields[2].trim().parse() {
            Ok(value) => value,
            Err(_) => continue,
        };
        let offset: u64 = match fields[3].trim().parse() {
            Ok(value) => value,
            Err(_) => continue,
        };
        let key = (group_id.to_string(), topic.to_string(), partition);
        let entry = offsets.entry(key).or_insert(offset);
        if offset > *entry {
            *entry = offset;
        }
    }
    offsets
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(id: &str, topics: &[&str], now_ms: i64) -> GroupMember {
        GroupMember::new(
            id,
            topics.iter().map(|topic| topic.to_string()).collect(),
            now_ms,
        )
    }

    fn partitions(topic: &str, count: u32) -> Vec<TopicPartition> {
        (0..count).map(|p| (topic.to_string(), p)).collect()
    }

    /// A fresh scratch directory for one test, removed on drop.
    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> TempDir {
            let unique = format!(
                "postline-group-test-{}-{}",
                label,
                std::process::id()
            );
            let path = std::env::temp_dir().join(unique);
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("create temp dir");
            TempDir { path }
        }

        fn file(&self, name: &str) -> PathBuf {
            self.path.join(name)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    #[test]
    fn member_topics_are_sorted_and_deduplicated() {
        let m = member("member-1", &["payments", "orders", "orders"], 100);
        assert_eq!(m.topics, vec!["orders".to_string(), "payments".to_string()]);
        assert!(m.subscribes_to("orders"));
        assert!(!m.subscribes_to("shipping"));
        assert_eq!(m.joined_ms, 100);
        assert_eq!(m.last_heartbeat_ms, 100);
    }

    #[test]
    fn join_leave_and_membership_queries() {
        let mut group = ConsumerGroup::new("billing-readers");
        assert_eq!(group.group_id(), "billing-readers");
        assert!(group.is_empty());
        assert!(group.join(member("member-2", &["orders"], 0)));
        assert!(group.join(member("member-1", &["orders"], 0)));
        assert_eq!(group.member_count(), 2);
        assert!(group.is_member("member-1"));
        assert!(!group.is_member("member-9"));
        // Members are listed sorted by id, not by join order.
        assert_eq!(
            group.member_ids(),
            vec!["member-1".to_string(), "member-2".to_string()]
        );
        assert_eq!(group.members()[0].member_id, "member-1");
        assert!(group.leave("member-1"));
        assert!(!group.leave("member-1"));
        assert_eq!(group.member_count(), 1);
    }

    #[test]
    fn rejoin_same_subscription_only_refreshes_heartbeat() {
        let mut group = ConsumerGroup::new("readers");
        assert!(group.join(member("member-1", &["orders"], 100)));
        let generation = group.generation();
        assert!(!group.join(member("member-1", &["orders"], 500)));
        assert_eq!(group.generation(), generation);
        let stored = group.member("member-1").expect("member exists");
        assert_eq!(stored.joined_ms, 100);
        assert_eq!(stored.last_heartbeat_ms, 500);
    }

    #[test]
    fn rejoin_with_new_subscription_counts_as_change() {
        let mut group = ConsumerGroup::new("readers");
        group.join(member("member-1", &["orders"], 0));
        let generation = group.generation();
        assert!(group.join(member("member-1", &["orders", "payments"], 10)));
        assert_eq!(group.generation(), generation + 1);
        assert_eq!(
            group.subscribed_topics(),
            vec!["orders".to_string(), "payments".to_string()]
        );
    }

    #[test]
    fn generation_increments_on_membership_changes_only() {
        let mut group = ConsumerGroup::new("readers");
        assert_eq!(group.generation(), 0);
        group.join(member("member-1", &["orders"], 0));
        assert_eq!(group.generation(), 1);
        group.join(member("member-2", &["orders"], 0));
        assert_eq!(group.generation(), 2);
        group.heartbeat("member-1", 1_000);
        assert_eq!(group.generation(), 2);
        group.leave("member-9");
        assert_eq!(group.generation(), 2);
        group.leave("member-2");
        assert_eq!(group.generation(), 3);
        // Evicting nobody leaves the generation alone.
        assert!(group.evict_expired(1_500, 10_000).is_empty());
        assert_eq!(group.generation(), 3);
        // One eviction round bumps it once, even for several members.
        group.join(member("member-3", &["orders"], 0));
        assert_eq!(group.generation(), 4);
        let evicted = group.evict_expired(100_000, 10_000);
        assert_eq!(evicted.len(), 2);
        assert_eq!(group.generation(), 5);
    }

    #[test]
    fn heartbeat_updates_and_rejects_unknown_members() {
        let mut group = ConsumerGroup::new("readers");
        group.join(member("member-1", &["orders"], 100));
        assert!(group.heartbeat("member-1", 900));
        assert_eq!(group.member("member-1").unwrap().last_heartbeat_ms, 900);
        // A stale heartbeat never moves the clock backwards.
        assert!(group.heartbeat("member-1", 300));
        assert_eq!(group.member("member-1").unwrap().last_heartbeat_ms, 900);
        assert!(!group.heartbeat("member-9", 900));
    }

    #[test]
    fn expiry_and_eviction_follow_session_timeout() {
        let mut group = ConsumerGroup::new("readers");
        group.join(member("member-1", &["orders"], 0));
        group.join(member("member-2", &["orders"], 0));
        group.heartbeat("member-2", 8_000);
        // At t=10000 with a 10000ms timeout, member-1 has been silent
        // for exactly the timeout and is still alive.
        assert!(group.expired_members(10_000, 10_000).is_empty());
        assert_eq!(
            group.expired_members(10_001, 10_000),
            vec!["member-1".to_string()]
        );
        // Reporting does not remove anyone.
        assert_eq!(group.member_count(), 2);
        let evicted = group.evict_expired(10_001, 10_000);
        assert_eq!(evicted, vec!["member-1".to_string()]);
        assert!(!group.is_member("member-1"));
        assert!(group.is_member("member-2"));
        // The evicted member can come back by joining again.
        assert!(group.join(member("member-1", &["orders"], 11_000)));
        assert_eq!(group.member_count(), 2);
    }

    #[test]
    fn assignment_splits_evenly_between_two_members() {
        let mut group = ConsumerGroup::new("readers");
        group.join(member("member-1", &["orders"], 0));
        group.join(member("member-2", &["orders"], 0));
        let assignment = group.assignment(&partitions("orders", 4));
        assert_eq!(
            assignment["member-1"],
            vec![("orders".to_string(), 0), ("orders".to_string(), 2)]
        );
        assert_eq!(
            assignment["member-2"],
            vec![("orders".to_string(), 1), ("orders".to_string(), 3)]
        );
    }

    #[test]
    fn assignment_is_balanced_with_remainder() {
        let mut group = ConsumerGroup::new("readers");
        for id in ["member-1", "member-2", "member-3"] {
            group.join(member(id, &["orders"], 0));
        }
        let assignment = group.assignment(&partitions("orders", 7));
        let counts: Vec<usize> = assignment.values().map(|list| list.len()).collect();
        assert_eq!(counts, vec![3, 2, 2]);
        // Every partition is assigned exactly once.
        let mut all: Vec<TopicPartition> = assignment.values().flatten().cloned().collect();
        all.sort();
        assert_eq!(all, partitions("orders", 7));
    }

    #[test]
    fn assignment_respects_subscriptions() {
        let mut group = ConsumerGroup::new("readers");
        group.join(member("member-1", &["orders"], 0));
        group.join(member("member-2", &["orders", "payments"], 0));
        group.join(member("member-3", &["shipping"], 0));
        let mut wanted = partitions("orders", 2);
        wanted.extend(partitions("payments", 2));
        wanted.extend(partitions("returns", 3)); // nobody reads this
        let assignment = group.assignment(&wanted);
        // Orders rotate between member-1 and member-2.
        assert_eq!(assignment["member-1"], vec![("orders".to_string(), 0)]);
        // Payments go entirely to member-2, the only subscriber.
        assert_eq!(
            assignment["member-2"],
            vec![
                ("orders".to_string(), 1),
                ("payments".to_string(), 0),
                ("payments".to_string(), 1),
            ]
        );
        // Member-3 subscribed to a topic with no partitions listed, but
        // still appears with an empty assignment.
        assert_eq!(assignment["member-3"], Vec::<TopicPartition>::new());
        // Unsubscribed partitions appear nowhere.
        let assigned: usize = assignment.values().map(|list| list.len()).sum();
        assert_eq!(assigned, 4);
    }

    #[test]
    fn assignment_is_deterministic_regardless_of_join_order() {
        let build = |order: &[&str]| {
            let mut group = ConsumerGroup::new("readers");
            for id in order {
                group.join(member(id, &["orders", "payments"], 0));
            }
            group
        };
        let mut wanted = partitions("payments", 3);
        wanted.extend(partitions("orders", 5));
        let first = build(&["member-1", "member-2", "member-3"]).assignment(&wanted);
        let second = build(&["member-3", "member-1", "member-2"]).assignment(&wanted);
        // Shuffling the input partition order changes nothing either.
        let mut shuffled = wanted.clone();
        shuffled.reverse();
        let third = build(&["member-2", "member-3", "member-1"]).assignment(&shuffled);
        assert_eq!(first, second);
        assert_eq!(first, third);
    }

    #[test]
    fn assignment_with_no_members_or_no_partitions() {
        let mut group = ConsumerGroup::new("readers");
        assert!(group.assignment(&partitions("orders", 4)).is_empty());
        group.join(member("member-1", &["orders"], 0));
        let assignment = group.assignment(&[]);
        assert_eq!(assignment.len(), 1);
        assert!(assignment["member-1"].is_empty());
        // Duplicate input partitions are assigned once.
        let mut dupes = partitions("orders", 2);
        dupes.extend(partitions("orders", 2));
        assert_eq!(group.assignment_for("member-1", &dupes).len(), 2);
        assert!(group.assignment_for("member-9", &dupes).is_empty());
    }

    #[test]
    fn assignment_rotates_each_topic_independently() {
        let mut group = ConsumerGroup::new("readers");
        group.join(member("member-1", &["alpha", "beta"], 0));
        group.join(member("member-2", &["alpha", "beta"], 0));
        let mut wanted = partitions("alpha", 3);
        wanted.extend(partitions("beta", 3));
        let assignment = group.assignment(&wanted);
        // Each topic starts its rotation at member-1, so member-1 gets
        // the extra partition of both topics: 2 + 2 against 1 + 1.
        assert_eq!(assignment["member-1"].len(), 4);
        assert_eq!(assignment["member-2"].len(), 2);
    }

    #[test]
    fn commits_are_monotonic() {
        let mut group = ConsumerGroup::new("readers");
        assert_eq!(group.committed_offset("orders", 0), None);
        group.commit_offset("orders", 0, 10);
        assert_eq!(group.committed_offset("orders", 0), Some(10));
        group.commit_offset("orders", 0, 4);
        assert_eq!(group.committed_offset("orders", 0), Some(10));
        group.commit_offset("orders", 0, 10);
        assert_eq!(group.committed_offset("orders", 0), Some(10));
        group.commit_offset("orders", 0, 25);
        assert_eq!(group.committed_offset("orders", 0), Some(25));
        // Other partitions are independent.
        assert_eq!(group.committed_offset("orders", 1), None);
        assert_eq!(group.committed_offset("payments", 0), None);
    }

    #[test]
    fn committed_offsets_are_sorted_rows() {
        let mut group = ConsumerGroup::new("readers");
        group.commit_offset("payments", 1, 7);
        group.commit_offset("orders", 2, 3);
        group.commit_offset("orders", 0, 9);
        assert_eq!(
            group.committed_offsets(),
            vec![
                ("orders".to_string(), 0, 9),
                ("orders".to_string(), 2, 3),
                ("payments".to_string(), 1, 7),
            ]
        );
        group.clear_offsets();
        assert!(group.committed_offsets().is_empty());
    }

    #[test]
    fn lag_math() {
        let mut group = ConsumerGroup::new("readers");
        // No commit: everything up to the watermark is lag.
        assert_eq!(group.lag("orders", 0, 100), 100);
        assert_eq!(group.lag("orders", 0, 0), 0);
        group.commit_offset("orders", 0, 30);
        assert_eq!(group.lag("orders", 0, 100), 70);
        assert_eq!(group.lag("orders", 0, 30), 0);
        // Commit beyond the watermark saturates at zero.
        assert_eq!(group.lag("orders", 0, 10), 0);
        group.commit_offset("orders", 1, 90);
        let watermarks = vec![
            ("orders".to_string(), 0, 100),
            ("orders".to_string(), 1, 100),
            ("orders".to_string(), 2, 50),
        ];
        assert_eq!(group.total_lag(&watermarks), 70 + 10 + 50);
        assert_eq!(group.total_lag(&[]), 0);
    }

    #[test]
    fn offsets_survive_membership_changes() {
        let mut group = ConsumerGroup::new("readers");
        group.join(member("member-1", &["orders"], 0));
        group.commit_offset("orders", 0, 42);
        group.leave("member-1");
        group.join(member("member-2", &["orders"], 10));
        assert_eq!(group.committed_offset("orders", 0), Some(42));
        assert_eq!(group.lag("orders", 0, 50), 8);
    }

    #[test]
    fn store_round_trip() {
        let dir = TempDir::new("round-trip");
        let store = OffsetStore::new(dir.file("offsets.tsv"));
        let mut offsets = BTreeMap::new();
        offsets.insert(("readers".to_string(), "orders".to_string(), 0), 10);
        offsets.insert(("readers".to_string(), "orders".to_string(), 1), 20);
        offsets.insert(("writers".to_string(), "payments".to_string(), 0), 5);
        store.save(&offsets).expect("save offsets");
        assert_eq!(store.load().expect("load offsets"), offsets);
        assert_eq!(
            store.load_group("readers").expect("load group"),
            vec![
                ("orders".to_string(), 0, 10),
                ("orders".to_string(), 1, 20),
            ]
        );
        assert!(store.load_group("absent").expect("load absent").is_empty());
        // The scratch file used for the atomic write is gone afterwards.
        assert!(!dir.file(".offsets.tsv.tmp").exists());
    }

    #[test]
    fn store_missing_file_loads_empty() {
        let dir = TempDir::new("missing");
        let store = OffsetStore::new(dir.file("nested").join("offsets.tsv"));
        assert!(store.load().expect("load missing").is_empty());
        // Saving creates parent directories.
        let mut offsets = BTreeMap::new();
        offsets.insert(("readers".to_string(), "orders".to_string(), 0), 1);
        store.save(&offsets).expect("save creates parents");
        assert_eq!(store.load().expect("reload"), offsets);
    }

    #[test]
    fn store_skips_malformed_lines() {
        let dir = TempDir::new("malformed");
        let path = dir.file("offsets.tsv");
        let contents = "\
# a comment line
readers\torders\t0\t10
not enough fields
readers\torders\tx\t10
readers\torders\t1\tmany
readers\torders\t2
\torders\t3\t10
readers\t\t3\t10

readers\tpayments\t0\t7\textra
readers\torders\t0\t4
readers\torders\t1\t33
";
        fs::write(&path, contents).expect("write fixture");
        let store = OffsetStore::new(&path);
        let loaded = store.load().expect("load with damage");
        assert_eq!(loaded.len(), 2);
        // The repeated key keeps the largest offset, not the last line.
        assert_eq!(
            loaded.get(&("readers".to_string(), "orders".to_string(), 0)),
            Some(&10)
        );
        assert_eq!(
            loaded.get(&("readers".to_string(), "orders".to_string(), 1)),
            Some(&33)
        );
    }

    #[test]
    fn save_group_merges_monotonically_and_keeps_other_groups() {
        let dir = TempDir::new("merge");
        let store = OffsetStore::new(dir.file("offsets.tsv"));
        let mut first = ConsumerGroup::new("readers");
        first.commit_offset("orders", 0, 50);
        first.commit_offset("orders", 1, 10);
        store.save_group(&first).expect("save first");

        let mut other = ConsumerGroup::new("writers");
        other.commit_offset("payments", 0, 3);
        store.save_group(&other).expect("save other");

        // A stale copy of the first group must not rewind stored values,
        // but its genuinely newer partition still lands.
        let mut stale = ConsumerGroup::new("readers");
        stale.commit_offset("orders", 0, 20);
        stale.commit_offset("orders", 1, 99);
        store.save_group(&stale).expect("save stale");

        assert_eq!(
            store.load_group("readers").expect("load readers"),
            vec![
                ("orders".to_string(), 0, 50),
                ("orders".to_string(), 1, 99),
            ]
        );
        assert_eq!(
            store.load_group("writers").expect("load writers"),
            vec![("payments".to_string(), 0, 3)]
        );
    }

    #[test]
    fn apply_to_group_restores_offsets() {
        let dir = TempDir::new("apply");
        let store = OffsetStore::new(dir.file("offsets.tsv"));
        let mut original = ConsumerGroup::new("readers");
        original.commit_offset("orders", 0, 12);
        original.commit_offset("payments", 2, 8);
        store.save_group(&original).expect("save original");

        let mut restored = ConsumerGroup::new("readers");
        let applied = store.apply_to_group(&mut restored).expect("apply");
        assert_eq!(applied, 2);
        assert_eq!(restored.committed_offset("orders", 0), Some(12));
        assert_eq!(restored.committed_offset("payments", 2), Some(8));

        // Applying onto a group that is already ahead never rewinds it.
        restored.commit_offset("orders", 0, 100);
        store.apply_to_group(&mut restored).expect("reapply");
        assert_eq!(restored.committed_offset("orders", 0), Some(100));

        // A group with nothing stored applies zero rows.
        let mut fresh = ConsumerGroup::new("newcomers");
        assert_eq!(store.apply_to_group(&mut fresh).expect("apply fresh"), 0);
    }

    #[test]
    fn parse_offsets_handles_crlf_and_whitespace_numbers() {
        let text = "readers\torders\t0\t10\r\nreaders\torders\t1\t 20 \n";
        let parsed = parse_offsets(text);
        assert_eq!(
            parsed.get(&("readers".to_string(), "orders".to_string(), 0)),
            Some(&10)
        );
        assert_eq!(
            parsed.get(&("readers".to_string(), "orders".to_string(), 1)),
            Some(&20)
        );
    }

    #[test]
    fn summary_mentions_group_state() {
        let mut group = ConsumerGroup::new("readers");
        group.join(member("member-1", &["orders"], 0));
        group.commit_offset("orders", 0, 5);
        let summary = group.summary();
        assert!(summary.contains("readers"));
        assert!(summary.contains("members 1"));
        assert_eq!(group.to_string(), summary);
    }
}
