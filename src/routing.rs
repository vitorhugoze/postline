//! Partition routing and name validation for the postline messaging system.
//!
//! This module answers one question: given a record (optionally carrying a
//! key) and a topic divided into a fixed number of partitions, which
//! partition should receive the record?
//!
//! Three strategies are supported:
//!
//! * **Key hash** — records that share a key always land on the same
//!   partition, which preserves per-key ordering for consumers that read a
//!   partition sequentially. The hash function is FNV-1a (64-bit) followed
//!   by a splitmix64-style avalanche finalizer, so even keys that differ in
//!   only their last byte spread evenly over the partition range. The hash
//!   is fully deterministic: the same key bytes produce the same value on
//!   every run, platform, and process, because it depends only on integer
//!   arithmetic with defined wraparound semantics.
//! * **Round robin** — keyless records are spread evenly by cycling through
//!   the partitions in order. The counter is atomic, so a single
//!   [`RoundRobin`] can be shared between producer threads.
//! * **Explicit** — the caller names the partition directly; an
//!   out-of-range choice is reported as an error instead of being silently
//!   remapped, because silently remapping would break ordering promises the
//!   caller may be relying on.
//!
//! A fourth helper, [`StickyPartitioner`], batches keyless records onto one
//! partition for a while before rotating. Sticking to one partition for a
//! batch lets the producer fill larger network frames and lets the broker
//! append sequentially, which is friendlier to disk caches than scattering
//! every record.
//!
//! The module also validates topic names and consumer group identifiers,
//! because both become directory names on disk and must be safe, portable,
//! and unambiguous.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

/// FNV-1a 64-bit offset basis.
const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
/// FNV-1a 64-bit prime.
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Avalanche finalizer in the splitmix64 style.
///
/// FNV-1a alone leaves the low bits of the hash weakly mixed for inputs
/// that differ only near the end, and partition selection uses
/// `hash % partitions`, which reads exactly those low bits when the
/// partition count is a power of two. Running the result through this
/// xor-shift/multiply cascade makes every output bit depend on every
/// input bit, so the modulo spreads keys evenly.
fn finalize(mut value: u64) -> u64 {
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^= value >> 31;
    value
}

/// Hashes a record key to a 64-bit value.
///
/// The algorithm is FNV-1a over the raw key bytes followed by an avalanche
/// finalizer. It is deterministic across runs and platforms and has no
/// dependence on process state, which is what makes key-based routing
/// stable: a producer restarted tomorrow routes `order-42` to the same
/// partition it used today, as long as the partition count is unchanged.
///
/// This is a routing hash, not a cryptographic one; it is designed for
/// speed and even distribution, not for resisting deliberate collisions.
pub fn hash_key(key: &[u8]) -> u64 {
    hash_key_seeded(key, 0)
}

/// Hashes a record key with an explicit seed mixed into the initial state.
///
/// Different seeds give effectively independent hash functions, which is
/// useful when the same key space must be spread twice for unrelated
/// purposes (for example, once for partition choice and once for choosing
/// a replica) without the two choices correlating. A seed of zero behaves
/// exactly like [`hash_key`].
pub fn hash_key_seeded(key: &[u8], seed: u64) -> u64 {
    // Fold the seed into the offset basis so that seed 0 reproduces the
    // plain FNV-1a starting point exactly.
    let mut hash = FNV_OFFSET_BASIS ^ seed.wrapping_mul(FNV_PRIME);
    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    // Mix the length in as well: without it, keys that are prefixes of one
    // another with trailing zero bytes would walk similar states.
    hash ^= key.len() as u64;
    finalize(hash)
}

/// Errors that can occur while choosing a partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoutingError {
    /// The topic has no partitions to route to. This normally means the
    /// topic does not exist yet or was created with an invalid count.
    NoPartitions,
    /// An explicit partition choice fell outside the valid range.
    PartitionOutOfRange {
        /// The partition the caller asked for.
        partition: u32,
        /// How many partitions the topic actually has; valid choices are
        /// `0..partitions`.
        partitions: u32,
    },
}

impl fmt::Display for RoutingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            RoutingError::NoPartitions => {
                write!(f, "cannot route to a topic with zero partitions")
            }
            RoutingError::PartitionOutOfRange {
                partition,
                partitions,
            } => write!(
                f,
                "partition {partition} is out of range for a topic with \
                 {partitions} partition(s)"
            ),
        }
    }
}

impl std::error::Error for RoutingError {}

/// An atomic round-robin counter for spreading keyless records.
///
/// Each call to [`next_partition`](RoundRobin::next_partition) returns the
/// next partition in sequence and advances the counter. Because the
/// counter is atomic, one instance can be shared across producer threads
/// with `&self` access; contention is a single atomic increment per
/// record, which is cheap compared with the network send that follows.
#[derive(Debug)]
pub struct RoundRobin {
    counter: AtomicU64,
}

impl RoundRobin {
    /// Creates a counter that starts by returning partition 0.
    pub fn new() -> Self {
        RoundRobin {
            counter: AtomicU64::new(0),
        }
    }

    /// Creates a counter whose first returned value is derived from
    /// `start`, i.e. the first call returns `start % partitions`.
    ///
    /// Starting different producers at different offsets avoids every
    /// producer hammering partition 0 first after a coordinated restart.
    pub fn starting_at(start: u64) -> Self {
        RoundRobin {
            counter: AtomicU64::new(start),
        }
    }

    /// Returns the next partition in the cycle and advances the counter.
    ///
    /// If `partitions` is zero there is nowhere to route, so this returns
    /// 0 without advancing; callers that need to detect that case should
    /// use [`choose_partition_with`], which reports it as an error.
    /// Returning 0 instead of panicking keeps a misconfigured producer
    /// from crashing on the hot path.
    pub fn next_partition(&self, partitions: u32) -> u32 {
        if partitions == 0 {
            return 0;
        }
        let ticket = self.counter.fetch_add(1, Ordering::Relaxed);
        (ticket % u64::from(partitions)) as u32
    }

    /// Returns how many tickets have been handed out so far (plus any
    /// starting offset). Useful for diagnostics and tests.
    pub fn current(&self) -> u64 {
        self.counter.load(Ordering::Relaxed)
    }

    /// Resets the counter back to zero, so the next call returns
    /// partition 0 again.
    pub fn reset(&self) {
        self.counter.store(0, Ordering::Relaxed);
    }
}

impl Default for RoundRobin {
    fn default() -> Self {
        Self::new()
    }
}

/// How a record's partition is chosen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionStrategy {
    /// Hash the record key; keyless records fall back to round robin.
    KeyHash,
    /// Ignore the key and cycle through partitions in order.
    RoundRobin,
    /// Always use the named partition; out-of-range is an error.
    Explicit(u32),
}

impl PartitionStrategy {
    /// Parses a strategy from configuration text.
    ///
    /// Accepted forms are `"key-hash"`, `"round-robin"`, and a bare
    /// non-negative integer such as `"3"` for an explicit partition.
    /// Surrounding whitespace is ignored. Anything else returns `None`.
    pub fn parse(text: &str) -> Option<Self> {
        let trimmed = text.trim();
        match trimmed {
            "key-hash" => Some(PartitionStrategy::KeyHash),
            "round-robin" => Some(PartitionStrategy::RoundRobin),
            _ => trimmed
                .parse::<u32>()
                .ok()
                .map(PartitionStrategy::Explicit),
        }
    }

    /// Renders the strategy in the same text form [`parse`] accepts, so
    /// `PartitionStrategy::parse(&strategy.as_str())` round-trips.
    ///
    /// [`parse`]: PartitionStrategy::parse
    pub fn as_str(&self) -> String {
        match *self {
            PartitionStrategy::KeyHash => "key-hash".to_string(),
            PartitionStrategy::RoundRobin => "round-robin".to_string(),
            PartitionStrategy::Explicit(partition) => partition.to_string(),
        }
    }
}

impl fmt::Display for PartitionStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.as_str())
    }
}

/// Chooses a partition for a record using the default policy: keyed
/// records are routed by key hash, keyless records by round robin.
///
/// If `partitions` is zero this returns 0; use [`choose_partition_with`]
/// when the zero case must be detected.
pub fn choose_partition(key: Option<&[u8]>, partitions: u32, round_robin: &RoundRobin) -> u32 {
    if partitions == 0 {
        return 0;
    }
    match key {
        Some(bytes) => (hash_key(bytes) % u64::from(partitions)) as u32,
        None => round_robin.next_partition(partitions),
    }
}

/// Chooses a partition under an explicit [`PartitionStrategy`].
///
/// Returns [`RoutingError::NoPartitions`] when `partitions` is zero, and
/// [`RoutingError::PartitionOutOfRange`] when an explicit strategy names a
/// partition the topic does not have. Under `KeyHash`, a keyless record
/// falls back to round robin, matching [`choose_partition`].
pub fn choose_partition_with(
    strategy: PartitionStrategy,
    key: Option<&[u8]>,
    partitions: u32,
    round_robin: &RoundRobin,
) -> Result<u32, RoutingError> {
    if partitions == 0 {
        return Err(RoutingError::NoPartitions);
    }
    match strategy {
        PartitionStrategy::KeyHash => Ok(choose_partition(key, partitions, round_robin)),
        PartitionStrategy::RoundRobin => Ok(round_robin.next_partition(partitions)),
        PartitionStrategy::Explicit(partition) => {
            if partition < partitions {
                Ok(partition)
            } else {
                Err(RoutingError::PartitionOutOfRange {
                    partition,
                    partitions,
                })
            }
        }
    }
}

/// A partitioner that sticks to one partition for a batch of records and
/// then rotates to the next.
///
/// Sticky batching trades a little short-term unevenness for much better
/// batching: consecutive records share a destination, so they can travel
/// in one network frame and be appended to one log segment. Over many
/// batches the load still evens out because the sticky partition rotates
/// through the whole range.
///
/// Unlike [`RoundRobin`], this type is single-threaded state: each
/// producer thread typically owns its own instance, ideally started at a
/// different partition so threads do not all stick to the same one.
#[derive(Clone, Debug)]
pub struct StickyPartitioner {
    batch_size: u32,
    current: Option<u32>,
    remaining_in_batch: u32,
    next_candidate: u32,
}

impl StickyPartitioner {
    /// Creates a partitioner that sends `batch_size` records to one
    /// partition before rotating. A `batch_size` of zero is treated as
    /// one, which degenerates to plain round robin.
    pub fn new(batch_size: u32) -> Self {
        StickyPartitioner {
            batch_size: batch_size.max(1),
            current: None,
            remaining_in_batch: 0,
            next_candidate: 0,
        }
    }

    /// Creates a partitioner whose first batch goes to `start` (taken
    /// modulo the partition count on first use).
    pub fn starting_at(batch_size: u32, start: u32) -> Self {
        StickyPartitioner {
            batch_size: batch_size.max(1),
            current: None,
            remaining_in_batch: 0,
            next_candidate: start,
        }
    }

    /// Returns the partition for the next record.
    ///
    /// The same partition is returned `batch_size` times in a row, then
    /// the partitioner rotates. If the partition count shrinks below the
    /// current sticky partition, the partitioner rotates immediately
    /// rather than returning an invalid partition. A `partitions` of zero
    /// returns 0 and leaves the state untouched.
    pub fn next(&mut self, partitions: u32) -> u32 {
        if partitions == 0 {
            return 0;
        }
        let needs_rotation = match self.current {
            None => true,
            Some(partition) => partition >= partitions || self.remaining_in_batch == 0,
        };
        if needs_rotation {
            let partition = self.next_candidate % partitions;
            self.current = Some(partition);
            self.remaining_in_batch = self.batch_size;
            self.next_candidate = partition.wrapping_add(1);
        }
        self.remaining_in_batch -= 1;
        self.current.expect("current set above")
    }

    /// Forgets the current batch; the next call starts a fresh batch on
    /// the following partition in the rotation.
    pub fn reset(&mut self) {
        self.current = None;
        self.remaining_in_batch = 0;
    }

    /// The partition the current batch is going to, or `None` before the
    /// first record (or after [`reset`](StickyPartitioner::reset)).
    pub fn current_partition(&self) -> Option<u32> {
        self.current
    }

    /// How many records remain in the current batch, including ones not
    /// yet sent. Zero means the next call rotates.
    pub fn remaining_in_batch(&self) -> u32 {
        self.remaining_in_batch
    }

    /// The configured batch size (after clamping zero up to one).
    pub fn batch_size(&self) -> u32 {
        self.batch_size
    }
}

/// Counts how a set of keys would distribute over `partitions` partitions
/// under key-hash routing.
///
/// The returned vector has one entry per partition; entry `i` is the
/// number of keys that hash to partition `i`. With zero partitions the
/// result is empty. This is a diagnostic tool: run it over a sample of
/// real keys before creating a topic to check that the key space spreads
/// evenly and no partition becomes a hotspot.
pub fn distribution(keys: &[&[u8]], partitions: u32) -> Vec<u64> {
    if partitions == 0 {
        return Vec::new();
    }
    let mut counts = vec![0u64; partitions as usize];
    for key in keys {
        let partition = (hash_key(key) % u64::from(partitions)) as usize;
        counts[partition] += 1;
    }
    counts
}

/// Measures how uneven a distribution is, as the ratio of the largest
/// bucket to the mean bucket size.
///
/// A perfectly even distribution scores exactly 1.0. A distribution where
/// the busiest partition carries twice the average load scores 2.0. An
/// empty slice, or one where every bucket is zero, scores 0.0 because
/// there is no load to be uneven about.
pub fn distribution_skew(counts: &[u64]) -> f64 {
    if counts.is_empty() {
        return 0.0;
    }
    let total: u64 = counts.iter().sum();
    if total == 0 {
        return 0.0;
    }
    let mean = total as f64 / counts.len() as f64;
    let max = *counts.iter().max().unwrap_or(&0) as f64;
    max / mean
}

/// Maximum length, in characters, of a topic name or group identifier.
pub const MAX_NAME_LENGTH: usize = 128;

/// Why a topic name or group identifier was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopicNameError {
    /// The name is empty.
    Empty,
    /// The name exceeds [`MAX_NAME_LENGTH`] characters.
    TooLong,
    /// The name contains a character outside ASCII letters, digits, `.`,
    /// `-`, and `_`. The offending character is included.
    InvalidCharacter(char),
    /// The name starts with `.` or `-`.
    BadStart,
    /// The name ends with `.` or `-`.
    BadEnd,
    /// The name contains two dots in a row, which would be ambiguous in
    /// file paths and metric names.
    ConsecutiveDots,
}

impl fmt::Display for TopicNameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            TopicNameError::Empty => write!(f, "name must not be empty"),
            TopicNameError::TooLong => {
                write!(f, "name exceeds {MAX_NAME_LENGTH} characters")
            }
            TopicNameError::InvalidCharacter(ch) => write!(
                f,
                "character {ch:?} is not allowed; use ASCII letters, \
                 digits, '.', '-' or '_'"
            ),
            TopicNameError::BadStart => {
                write!(f, "name must not start with '.' or '-'")
            }
            TopicNameError::BadEnd => {
                write!(f, "name must not end with '.' or '-'")
            }
            TopicNameError::ConsecutiveDots => {
                write!(f, "name must not contain consecutive dots")
            }
        }
    }
}

impl std::error::Error for TopicNameError {}

/// Shared validation behind [`validate_topic_name`] and
/// [`validate_group_id`]; both follow identical rules.
fn validate_name(name: &str) -> Result<(), TopicNameError> {
    if name.is_empty() {
        return Err(TopicNameError::Empty);
    }
    if name.chars().count() > MAX_NAME_LENGTH {
        return Err(TopicNameError::TooLong);
    }
    // A name made only of dots (".", "..", "...") is a path traversal
    // hazard once it becomes a directory name; the start/end checks below
    // already reject those, but keep the intent explicit.
    if name.bytes().all(|b| b == b'.') {
        return Err(TopicNameError::BadStart);
    }
    let mut previous_was_dot = false;
    for (index, ch) in name.chars().enumerate() {
        let allowed = ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_');
        if !allowed {
            return Err(TopicNameError::InvalidCharacter(ch));
        }
        if index == 0 && (ch == '.' || ch == '-') {
            return Err(TopicNameError::BadStart);
        }
        if ch == '.' && previous_was_dot {
            return Err(TopicNameError::ConsecutiveDots);
        }
        previous_was_dot = ch == '.';
    }
    if let Some(last) = name.chars().last() {
        if last == '.' || last == '-' {
            return Err(TopicNameError::BadEnd);
        }
    }
    Ok(())
}

/// Validates a topic name.
///
/// Rules: 1 to 128 characters; ASCII letters, digits, `.`, `-`, and `_`
/// only; must not start or end with `.` or `-`; no consecutive dots; not
/// `.` or `..` or any all-dots name. These rules keep topic names safe as
/// directory names on every common filesystem and unambiguous inside
/// metric names and log lines.
pub fn validate_topic_name(name: &str) -> Result<(), TopicNameError> {
    validate_name(name)
}

/// Validates a consumer group identifier, using the same rules as topic
/// names (see [`validate_topic_name`]).
pub fn validate_group_id(id: &str) -> Result<(), TopicNameError> {
    validate_name(id)
}

/// Convenience predicate form of [`validate_topic_name`].
pub fn is_valid_topic_name(name: &str) -> bool {
    validate_topic_name(name).is_ok()
}

/// Builds the name of the dead-letter topic that receives records a
/// consumer could not process.
///
/// The suffix is appended after a dot: topic `orders` with suffix `dlq`
/// becomes `orders.dlq`. If the suffix already starts with a dot it is
/// used as-is, and an empty suffix falls back to `dlq`. The result is
/// truncated if needed so it stays within the name length limit, keeping
/// the suffix intact because the suffix is what marks the topic's role.
pub fn dead_letter_topic_name(topic: &str, suffix: &str) -> String {
    let suffix = if suffix.is_empty() { "dlq" } else { suffix };
    let separator = if suffix.starts_with('.') { "" } else { "." };
    let tail = format!("{separator}{suffix}");
    if topic.len() + tail.len() <= MAX_NAME_LENGTH {
        return format!("{topic}{tail}");
    }
    let keep = MAX_NAME_LENGTH.saturating_sub(tail.len());
    let mut truncated: String = topic.chars().take(keep).collect();
    // Truncation could leave a trailing dot or dash, which would make the
    // name invalid; trim those before appending the suffix.
    while truncated.ends_with('.') || truncated.ends_with('-') {
        truncated.pop();
    }
    format!("{truncated}{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_deterministic() {
        for key in [&b"order-42"[..], b"customer-7", b"", b"a", b"warehouse-north"] {
            assert_eq!(hash_key(key), hash_key(key));
        }
    }

    #[test]
    fn hash_differs_for_different_keys() {
        assert_ne!(hash_key(b"order-42"), hash_key(b"order-43"));
        assert_ne!(hash_key(b"customer-7"), hash_key(b"customer-8"));
        assert_ne!(hash_key(b""), hash_key(b"a"));
    }

    #[test]
    fn seeded_hash_with_zero_seed_matches_plain() {
        assert_eq!(hash_key_seeded(b"order-42", 0), hash_key(b"order-42"));
    }

    #[test]
    fn seeded_hash_changes_with_seed() {
        let base = hash_key_seeded(b"order-42", 1);
        assert_ne!(base, hash_key_seeded(b"order-42", 2));
        assert_ne!(base, hash_key(b"order-42"));
        // Same seed, same result.
        assert_eq!(base, hash_key_seeded(b"order-42", 1));
    }

    #[test]
    fn distribution_spreads_synthetic_keys_evenly() {
        let keys: Vec<Vec<u8>> = (0..1000)
            .map(|i| format!("order-{i}").into_bytes())
            .collect();
        let key_refs: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
        let counts = distribution(&key_refs, 8);
        assert_eq!(counts.len(), 8);
        assert_eq!(counts.iter().sum::<u64>(), 1000);
        for (partition, count) in counts.iter().enumerate() {
            assert!(
                *count > 50,
                "partition {partition} got only {count} of 1000 keys (need >5%)"
            );
        }
    }

    #[test]
    fn distribution_with_zero_partitions_is_empty() {
        let keys: Vec<&[u8]> = vec![b"order-42"];
        assert!(distribution(&keys, 0).is_empty());
    }

    #[test]
    fn distribution_of_no_keys_is_all_zeros() {
        assert_eq!(distribution(&[], 4), vec![0, 0, 0, 0]);
    }

    #[test]
    fn round_robin_cycles_in_order() {
        let rr = RoundRobin::new();
        let sequence: Vec<u32> = (0..7).map(|_| rr.next_partition(3)).collect();
        assert_eq!(sequence, vec![0, 1, 2, 0, 1, 2, 0]);
        assert_eq!(rr.current(), 7);
    }

    #[test]
    fn round_robin_wraps_around() {
        let rr = RoundRobin::starting_at(5);
        assert_eq!(rr.next_partition(4), 1);
        assert_eq!(rr.next_partition(4), 2);
        assert_eq!(rr.next_partition(4), 3);
        assert_eq!(rr.next_partition(4), 0);
    }

    #[test]
    fn round_robin_zero_partitions_returns_zero() {
        let rr = RoundRobin::new();
        assert_eq!(rr.next_partition(0), 0);
        // The counter must not advance when there is nowhere to route.
        assert_eq!(rr.current(), 0);
    }

    #[test]
    fn round_robin_reset_restarts_sequence() {
        let rr = RoundRobin::new();
        rr.next_partition(4);
        rr.next_partition(4);
        rr.reset();
        assert_eq!(rr.current(), 0);
        assert_eq!(rr.next_partition(4), 0);
    }

    #[test]
    fn round_robin_default_starts_at_zero() {
        let rr = RoundRobin::default();
        assert_eq!(rr.current(), 0);
        assert_eq!(rr.next_partition(2), 0);
    }

    #[test]
    fn choose_partition_keyed_is_stable() {
        let rr = RoundRobin::new();
        let first = choose_partition(Some(b"order-42"), 12, &rr);
        for _ in 0..10 {
            assert_eq!(choose_partition(Some(b"order-42"), 12, &rr), first);
        }
        assert!(first < 12);
        // Keyed routing must not consume round-robin tickets.
        assert_eq!(rr.current(), 0);
    }

    #[test]
    fn choose_partition_keyless_uses_round_robin() {
        let rr = RoundRobin::new();
        assert_eq!(choose_partition(None, 2, &rr), 0);
        assert_eq!(choose_partition(None, 2, &rr), 1);
        assert_eq!(choose_partition(None, 2, &rr), 0);
    }

    #[test]
    fn choose_partition_zero_partitions_returns_zero() {
        let rr = RoundRobin::new();
        assert_eq!(choose_partition(Some(b"order-42"), 0, &rr), 0);
        assert_eq!(choose_partition(None, 0, &rr), 0);
    }

    #[test]
    fn strategy_parse_and_render_round_trip() {
        for strategy in [
            PartitionStrategy::KeyHash,
            PartitionStrategy::RoundRobin,
            PartitionStrategy::Explicit(0),
            PartitionStrategy::Explicit(17),
        ] {
            assert_eq!(PartitionStrategy::parse(&strategy.as_str()), Some(strategy));
        }
        assert_eq!(
            PartitionStrategy::parse("  key-hash  "),
            Some(PartitionStrategy::KeyHash)
        );
        assert_eq!(PartitionStrategy::parse("nonsense"), None);
        assert_eq!(PartitionStrategy::parse("-1"), None);
        assert_eq!(PartitionStrategy::parse(""), None);
        assert_eq!(PartitionStrategy::parse("1.5"), None);
    }

    #[test]
    fn explicit_strategy_in_range() {
        let rr = RoundRobin::new();
        assert_eq!(
            choose_partition_with(PartitionStrategy::Explicit(2), None, 4, &rr),
            Ok(2)
        );
        // An explicit choice wins even when a key is present.
        assert_eq!(
            choose_partition_with(
                PartitionStrategy::Explicit(1),
                Some(b"order-42"),
                4,
                &rr
            ),
            Ok(1)
        );
    }

    #[test]
    fn explicit_strategy_out_of_range_errors() {
        let rr = RoundRobin::new();
        assert_eq!(
            choose_partition_with(PartitionStrategy::Explicit(4), None, 4, &rr),
            Err(RoutingError::PartitionOutOfRange {
                partition: 4,
                partitions: 4
            })
        );
        assert_eq!(
            choose_partition_with(PartitionStrategy::Explicit(99), None, 4, &rr),
            Err(RoutingError::PartitionOutOfRange {
                partition: 99,
                partitions: 4
            })
        );
    }

    #[test]
    fn zero_partitions_errors_for_every_strategy() {
        let rr = RoundRobin::new();
        for strategy in [
            PartitionStrategy::KeyHash,
            PartitionStrategy::RoundRobin,
            PartitionStrategy::Explicit(0),
        ] {
            assert_eq!(
                choose_partition_with(strategy, Some(b"order-42"), 0, &rr),
                Err(RoutingError::NoPartitions)
            );
        }
    }

    #[test]
    fn round_robin_strategy_ignores_key() {
        let rr = RoundRobin::new();
        assert_eq!(
            choose_partition_with(
                PartitionStrategy::RoundRobin,
                Some(b"order-42"),
                3,
                &rr
            ),
            Ok(0)
        );
        assert_eq!(
            choose_partition_with(
                PartitionStrategy::RoundRobin,
                Some(b"order-42"),
                3,
                &rr
            ),
            Ok(1)
        );
    }

    #[test]
    fn key_hash_strategy_keyless_falls_back() {
        let rr = RoundRobin::new();
        assert_eq!(
            choose_partition_with(PartitionStrategy::KeyHash, None, 2, &rr),
            Ok(0)
        );
        assert_eq!(
            choose_partition_with(PartitionStrategy::KeyHash, None, 2, &rr),
            Ok(1)
        );
    }

    #[test]
    fn sticky_partitioner_batches_then_rotates() {
        let mut sticky = StickyPartitioner::new(3);
        let sequence: Vec<u32> = (0..9).map(|_| sticky.next(4)).collect();
        assert_eq!(sequence, vec![0, 0, 0, 1, 1, 1, 2, 2, 2]);
    }

    #[test]
    fn sticky_partitioner_wraps_to_first_partition() {
        let mut sticky = StickyPartitioner::new(2);
        let sequence: Vec<u32> = (0..8).map(|_| sticky.next(2)).collect();
        assert_eq!(sequence, vec![0, 0, 1, 1, 0, 0, 1, 1]);
    }

    #[test]
    fn sticky_partitioner_batch_size_one_is_round_robin() {
        let mut sticky = StickyPartitioner::new(1);
        let sequence: Vec<u32> = (0..5).map(|_| sticky.next(3)).collect();
        assert_eq!(sequence, vec![0, 1, 2, 0, 1]);
    }

    #[test]
    fn sticky_partitioner_zero_batch_size_clamps_to_one() {
        let mut sticky = StickyPartitioner::new(0);
        assert_eq!(sticky.batch_size(), 1);
        assert_eq!(sticky.next(3), 0);
        assert_eq!(sticky.next(3), 1);
    }

    #[test]
    fn sticky_partitioner_reports_state() {
        let mut sticky = StickyPartitioner::new(4);
        assert_eq!(sticky.current_partition(), None);
        assert_eq!(sticky.next(6), 0);
        assert_eq!(sticky.current_partition(), Some(0));
        assert_eq!(sticky.remaining_in_batch(), 3);
        sticky.reset();
        assert_eq!(sticky.current_partition(), None);
        assert_eq!(sticky.remaining_in_batch(), 0);
        // After reset the rotation continues where it left off.
        assert_eq!(sticky.next(6), 1);
    }

    #[test]
    fn sticky_partitioner_starting_at_offsets_first_batch() {
        let mut sticky = StickyPartitioner::starting_at(2, 5);
        assert_eq!(sticky.next(4), 1);
        assert_eq!(sticky.next(4), 1);
        assert_eq!(sticky.next(4), 2);
    }

    #[test]
    fn sticky_partitioner_survives_partition_shrink() {
        let mut sticky = StickyPartitioner::starting_at(10, 7);
        assert_eq!(sticky.next(8), 7);
        // Topic shrinks to 4 partitions mid-batch: must rotate at once.
        let next = sticky.next(4);
        assert!(next < 4);
    }

    #[test]
    fn sticky_partitioner_zero_partitions_returns_zero() {
        let mut sticky = StickyPartitioner::new(3);
        assert_eq!(sticky.next(0), 0);
        assert_eq!(sticky.current_partition(), None);
    }

    #[test]
    fn skew_of_perfect_distribution_is_one() {
        assert_eq!(distribution_skew(&[25, 25, 25, 25]), 1.0);
        assert_eq!(distribution_skew(&[7]), 1.0);
    }

    #[test]
    fn skew_measures_hot_partition() {
        // Mean is 25, max is 50, ratio is exactly 2.
        assert_eq!(distribution_skew(&[50, 10, 20, 20]), 2.0);
        // Everything on one of four partitions: ratio 4.
        assert_eq!(distribution_skew(&[100, 0, 0, 0]), 4.0);
    }

    #[test]
    fn skew_of_empty_or_zero_is_zero() {
        assert_eq!(distribution_skew(&[]), 0.0);
        assert_eq!(distribution_skew(&[0, 0, 0]), 0.0);
    }

    #[test]
    fn valid_topic_names() {
        for name in [
            "orders",
            "orders.created",
            "order-events",
            "order_events",
            "orders.v2",
            "a",
            "A1",
            "topic-1_test.v3",
            "123",
        ] {
            assert_eq!(validate_topic_name(name), Ok(()), "expected {name:?} valid");
            assert!(is_valid_topic_name(name));
        }
        let longest = "a".repeat(MAX_NAME_LENGTH);
        assert!(is_valid_topic_name(&longest));
    }

    #[test]
    fn invalid_topic_names() {
        let cases: &[(&str, TopicNameError)] = &[
            ("", TopicNameError::Empty),
            (".", TopicNameError::BadStart),
            ("..", TopicNameError::BadStart),
            ("...", TopicNameError::BadStart),
            (".orders", TopicNameError::BadStart),
            ("-orders", TopicNameError::BadStart),
            ("orders.", TopicNameError::BadEnd),
            ("orders-", TopicNameError::BadEnd),
            ("orders..created", TopicNameError::ConsecutiveDots),
            ("orders created", TopicNameError::InvalidCharacter(' ')),
            ("orders/created", TopicNameError::InvalidCharacter('/')),
            ("orders:created", TopicNameError::InvalidCharacter(':')),
            ("orders+created", TopicNameError::InvalidCharacter('+')),
        ];
        for (name, expected) in cases {
            assert_eq!(
                validate_topic_name(name),
                Err(*expected),
                "wrong error for {name:?}"
            );
            assert!(!is_valid_topic_name(name));
        }
        let too_long = "a".repeat(MAX_NAME_LENGTH + 1);
        assert_eq!(validate_topic_name(&too_long), Err(TopicNameError::TooLong));
    }

    #[test]
    fn group_id_uses_same_rules() {
        assert_eq!(validate_group_id("billing-workers"), Ok(()));
        assert_eq!(validate_group_id(""), Err(TopicNameError::Empty));
        assert_eq!(
            validate_group_id("bad group"),
            Err(TopicNameError::InvalidCharacter(' '))
        );
        let too_long = "g".repeat(MAX_NAME_LENGTH + 1);
        assert_eq!(validate_group_id(&too_long), Err(TopicNameError::TooLong));
    }

    #[test]
    fn dead_letter_name_appends_suffix() {
        assert_eq!(dead_letter_topic_name("orders", "dlq"), "orders.dlq");
        assert_eq!(
            dead_letter_topic_name("orders.created", "failed"),
            "orders.created.failed"
        );
        assert_eq!(dead_letter_topic_name("orders", ".dlq"), "orders.dlq");
        assert_eq!(dead_letter_topic_name("orders", ""), "orders.dlq");
        assert!(is_valid_topic_name(&dead_letter_topic_name("orders", "dlq")));
    }

    #[test]
    fn dead_letter_name_truncates_long_topics() {
        let topic = "a".repeat(MAX_NAME_LENGTH);
        let name = dead_letter_topic_name(&topic, "dlq");
        assert_eq!(name.len(), MAX_NAME_LENGTH);
        assert!(name.ends_with(".dlq"));
        assert!(is_valid_topic_name(&name));
    }

    #[test]
    fn error_messages_are_descriptive() {
        assert!(RoutingError::NoPartitions.to_string().contains("zero"));
        let range = RoutingError::PartitionOutOfRange {
            partition: 9,
            partitions: 4,
        };
        assert!(range.to_string().contains('9'));
        assert!(range.to_string().contains('4'));
        assert!(TopicNameError::Empty.to_string().contains("empty"));
        assert!(TopicNameError::ConsecutiveDots
            .to_string()
            .contains("consecutive"));
    }
}
