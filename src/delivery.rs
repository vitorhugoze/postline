//! Delivery tracking with retry scheduling for the postline messaging system.
//!
//! A delivery is registered when handed to a consumer, then ends by being
//! acknowledged, rejected (which schedules another attempt after an
//! exponentially growing delay), or dead-lettered once its attempt budget
//! runs out. Time is always supplied by the caller as a millisecond
//! timestamp, so every scheduling decision is deterministic and testable.

use std::collections::BTreeMap;
use std::fmt;

/// How long to wait between delivery attempts, and when to give up. The
/// delay before retry `n` is `base_delay_ms * multiplier^(n - 1)`, capped.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RetryPolicy {
    /// Total attempts allowed, including the first delivery.
    pub max_attempts: u32,
    /// Delay before the first retry, in milliseconds.
    pub base_delay_ms: u64,
    /// Upper bound for any single delay, in milliseconds.
    pub max_delay_ms: u64,
    /// Growth factor applied to the delay after each failed attempt.
    pub backoff_multiplier: f64,
}

impl RetryPolicy {
    /// Creates a policy with the conventional doubling backoff.
    pub fn new(max_attempts: u32, base_delay_ms: u64, max_delay_ms: u64) -> Self {
        RetryPolicy {
            max_attempts,
            base_delay_ms,
            max_delay_ms,
            backoff_multiplier: 2.0,
        }
    }

    /// Creates a policy with a custom backoff multiplier.
    pub fn with_multiplier(
        max_attempts: u32,
        base_delay_ms: u64,
        max_delay_ms: u64,
        backoff_multiplier: f64,
    ) -> Self {
        RetryPolicy {
            max_attempts,
            base_delay_ms,
            max_delay_ms,
            backoff_multiplier,
        }
    }

    /// A policy that never retries: the first failure dead-letters.
    pub fn no_retry() -> Self {
        RetryPolicy::new(1, 0, 0)
    }

    /// A policy that retries after a fixed delay, without growth.
    pub fn fixed(max_attempts: u32, delay_ms: u64) -> Self {
        RetryPolicy::with_multiplier(max_attempts, delay_ms, delay_ms, 1.0)
    }

    /// Checks that the policy values form a usable schedule.
    ///
    /// Returns a human readable explanation of the first problem found.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_attempts == 0 {
            return Err("max_attempts must be at least 1".to_string());
        }
        if self.max_delay_ms < self.base_delay_ms {
            return Err("max_delay_ms must not be smaller than base_delay_ms".to_string());
        }
        if !self.backoff_multiplier.is_finite() {
            return Err("backoff_multiplier must be a finite number".to_string());
        }
        if self.backoff_multiplier <= 0.0 {
            return Err("backoff_multiplier must be greater than zero".to_string());
        }
        Ok(())
    }

    /// Delay before retry number `attempt`, in milliseconds.
    ///
    /// `attempt` counts retries starting at 1: `delay_for_attempt(1)` is
    /// the wait after the first failure. Attempt 0 is treated as the
    /// first retry so callers cannot produce a negative exponent. The
    /// result is capped at `max_delay_ms` and computed without overflow
    /// even for very large attempt numbers.
    pub fn delay_for_attempt(&self, attempt: u32) -> u64 {
        if self.base_delay_ms == 0 || self.max_delay_ms == 0 {
            return 0;
        }
        let exponent = attempt.saturating_sub(1);
        // Work in floating point, but stop early once the value is far
        // beyond the cap so huge exponents stay cheap and finite.
        let scaled = self.base_delay_ms as f64
            * self.backoff_multiplier.powi(exponent.min(1024) as i32);
        if !scaled.is_finite() || scaled >= self.max_delay_ms as f64 {
            return self.max_delay_ms;
        }
        if scaled <= 0.0 {
            return 0;
        }
        // Round to the nearest millisecond; a positive base delay should
        // never collapse to a zero wait for early attempts.
        let rounded = scaled.round() as u64;
        rounded.min(self.max_delay_ms)
    }

    /// Delay before retry number `attempt`, varied by up to a quarter in
    /// either direction using a deterministic generator seeded by `seed`.
    ///
    /// The same `(attempt, seed)` pair always yields the same delay,
    /// which makes schedules reproducible in tests and logs, while
    /// different seeds spread a fleet of consumers across a window
    /// instead of letting them retry in lockstep. The result never
    /// exceeds `max_delay_ms` by more than the jitter fraction, and a
    /// zero base delay stays zero.
    pub fn delay_with_jitter(&self, attempt: u32, seed: u64) -> u64 {
        let base = self.delay_for_attempt(attempt);
        if base == 0 {
            return 0;
        }
        // SplitMix64: a small, well-distributed deterministic generator.
        // Mixing the attempt into the seed decorrelates successive
        // retries of the same message from one another.
        let mut state = seed ^ (attempt as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        // Map the low 53 bits onto [0.0, 1.0), then onto [-0.25, 0.25).
        let unit = (z >> 11) as f64 / (1u64 << 53) as f64;
        let factor = 0.75 + unit * 0.5;
        let jittered = (base as f64 * factor).round();
        if jittered <= 0.0 {
            0
        } else if jittered >= u64::MAX as f64 {
            u64::MAX
        } else {
            jittered as u64
        }
    }

    /// Returns true once `attempts_made` failures have used up the budget.
    pub fn should_dead_letter(&self, attempts_made: u32) -> bool {
        attempts_made >= self.max_attempts
    }

    /// How many attempts remain after `attempts_made` failures.
    pub fn attempts_remaining(&self, attempts_made: u32) -> u32 {
        self.max_attempts.saturating_sub(attempts_made)
    }

    /// Total waiting time across every retry the policy allows, in
    /// milliseconds. Useful for estimating worst-case redelivery latency.
    pub fn total_backoff_ms(&self) -> u64 {
        let mut total: u64 = 0;
        for attempt in 1..self.max_attempts {
            total = total.saturating_add(self.delay_for_attempt(attempt));
        }
        total
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy::new(5, 1_000, 60_000)
    }
}

/// Identity of one stored message: its topic, partition, and offset.
///
/// Ordering is by topic, then partition, then offset, which gives every
/// listing produced by the tracker a stable, readable order.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DeliveryKey {
    pub topic: String,
    pub partition: u32,
    pub offset: u64,
}

impl DeliveryKey {
    pub fn new(topic: impl Into<String>, partition: u32, offset: u64) -> Self {
        DeliveryKey {
            topic: topic.into(),
            partition,
            offset,
        }
    }
}

impl fmt::Display for DeliveryKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}[{}]@{}", self.topic, self.partition, self.offset)
    }
}

/// What happened when a pending delivery was settled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryOutcome {
    /// The consumer confirmed handling; the entry was removed.
    Acknowledged,
    /// The consumer refused the message; it becomes eligible for
    /// redelivery at `ready_at_ms`, after `delay_ms` of waiting. The
    /// `attempt` field is the number of attempts made so far.
    Redeliver {
        attempt: u32,
        delay_ms: u64,
        ready_at_ms: i64,
    },
    /// The attempt budget ran out; the entry was removed and the caller
    /// is responsible for parking the message somewhere inspectable.
    DeadLetter { attempts: u32 },
    /// No pending delivery existed for the key. This happens when a
    /// settlement arrives twice, or after a restart lost the entry.
    Unknown,
}

/// One message currently handed out and awaiting settlement.
#[derive(Clone, Debug)]
pub struct PendingDelivery {
    pub key: DeliveryKey,
    /// Number of times this message has been handed out.
    pub attempts: u32,
    /// When the message was first handed out, in milliseconds.
    pub first_delivered_ms: i64,
    /// When the message was most recently handed out, in milliseconds.
    pub last_delivered_ms: i64,
    /// Earliest time the message may be handed out again. For a fresh
    /// delivery this equals the delivery time; after a rejection it is
    /// pushed into the future by the retry delay.
    pub ready_at_ms: i64,
    /// Label of the member currently holding the message. Empty when the
    /// holder left and the message is waiting for a new holder.
    pub member_id: String,
}

impl PendingDelivery {
    /// How long the message has been in flight since first delivery.
    pub fn age_ms(&self, now_ms: i64) -> i64 {
        now_ms.saturating_sub(self.first_delivered_ms)
    }

    /// How long since the most recent hand-out, without settlement.
    pub fn idle_ms(&self, now_ms: i64) -> i64 {
        now_ms.saturating_sub(self.last_delivered_ms)
    }
}

/// Counters describing everything a tracker has seen since creation.
///
/// `pending` is a snapshot of the current set size; the other fields are
/// cumulative totals that only ever increase.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeliveryStats {
    pub pending: usize,
    pub total_registered: u64,
    pub total_acknowledged: u64,
    pub total_rejected: u64,
    pub total_dead_lettered: u64,
}

impl DeliveryStats {
    /// Settlements that ended a delivery for good.
    pub fn total_settled(&self) -> u64 {
        self.total_acknowledged
            .saturating_add(self.total_dead_lettered)
    }
}


/// Tracks every in-flight delivery and schedules retries.
///
/// The tracker is deliberately passive: it never sends anything and never
/// sleeps. Callers register a delivery when they hand a message out,
/// settle it when the consumer answers, and periodically ask which
/// entries are ready for redelivery or have been held too long. All
/// listings are sorted by [`DeliveryKey`] so behaviour is deterministic
/// regardless of insertion order.
#[derive(Clone, Debug)]
pub struct DeliveryTracker {
    policy: RetryPolicy,
    pending: BTreeMap<DeliveryKey, PendingDelivery>,
    total_registered: u64,
    total_acknowledged: u64,
    total_rejected: u64,
    total_dead_lettered: u64,
}

impl DeliveryTracker {
    pub fn new(policy: RetryPolicy) -> Self {
        DeliveryTracker {
            policy,
            pending: BTreeMap::new(),
            total_registered: 0,
            total_acknowledged: 0,
            total_rejected: 0,
            total_dead_lettered: 0,
        }
    }

    /// A tracker using the default retry policy.
    pub fn with_default_policy() -> Self {
        DeliveryTracker::new(RetryPolicy::default())
    }

    pub fn policy(&self) -> &RetryPolicy {
        &self.policy
    }

    /// Replaces the retry policy. Existing pending entries keep their
    /// attempt counts; the new policy governs future rejections.
    pub fn set_policy(&mut self, policy: RetryPolicy) {
        self.policy = policy;
    }

    /// Records that `key` was handed to `member_id` at `now_ms`.
    ///
    /// Returns the attempt number for this hand-out, starting at 1.
    /// Registering a key that is already pending counts as another
    /// attempt: the attempt counter grows, the last-delivery time and
    /// holder are updated, the first-delivery time is preserved, and
    /// the entry becomes ready immediately (it is, after all, being
    /// delivered right now).
    pub fn register(&mut self, key: DeliveryKey, member_id: &str, now_ms: i64) -> u32 {
        self.total_registered = self.total_registered.saturating_add(1);
        match self.pending.get_mut(&key) {
            Some(entry) => {
                entry.attempts = entry.attempts.saturating_add(1);
                entry.last_delivered_ms = now_ms;
                entry.ready_at_ms = now_ms;
                entry.member_id = member_id.to_string();
                entry.attempts
            }
            None => {
                let entry = PendingDelivery {
                    key: key.clone(),
                    attempts: 1,
                    first_delivered_ms: now_ms,
                    last_delivered_ms: now_ms,
                    ready_at_ms: now_ms,
                    member_id: member_id.to_string(),
                };
                self.pending.insert(key, entry);
                1
            }
        }
    }

    /// Settles `key` as successfully handled and removes it.
    ///
    /// Acknowledging a key that is not pending returns
    /// [`DeliveryOutcome::Unknown`] and changes nothing, so duplicate
    /// confirmations are harmless.
    pub fn acknowledge(&mut self, key: &DeliveryKey) -> DeliveryOutcome {
        if self.pending.remove(key).is_some() {
            self.total_acknowledged = self.total_acknowledged.saturating_add(1);
            DeliveryOutcome::Acknowledged
        } else {
            DeliveryOutcome::Unknown
        }
    }

    /// Settles `key` as refused by its holder at `now_ms`.
    ///
    /// If the attempt budget is exhausted the entry is removed and
    /// [`DeliveryOutcome::DeadLetter`] is returned. Otherwise the entry
    /// stays pending with its ready time pushed out by the policy delay
    /// for the attempt that just failed, and
    /// [`DeliveryOutcome::Redeliver`] describes the schedule. Rejecting
    /// an unknown key returns [`DeliveryOutcome::Unknown`].
    pub fn reject(&mut self, key: &DeliveryKey, now_ms: i64) -> DeliveryOutcome {
        let attempts = match self.pending.get(key) {
            Some(entry) => entry.attempts,
            None => return DeliveryOutcome::Unknown,
        };
        self.total_rejected = self.total_rejected.saturating_add(1);
        if self.policy.should_dead_letter(attempts) {
            self.pending.remove(key);
            self.total_dead_lettered = self.total_dead_lettered.saturating_add(1);
            return DeliveryOutcome::DeadLetter { attempts };
        }
        let delay_ms = self.policy.delay_for_attempt(attempts);
        let ready_at_ms = now_ms.saturating_add(delay_ms as i64);
        if let Some(entry) = self.pending.get_mut(key) {
            entry.ready_at_ms = ready_at_ms;
        }
        DeliveryOutcome::Redeliver {
            attempt: attempts,
            delay_ms,
            ready_at_ms,
        }
    }

    /// Like [`DeliveryTracker::reject`], but the wait is jittered using
    /// `seed` so many consumers rejecting at once spread their retries.
    pub fn reject_with_jitter(
        &mut self,
        key: &DeliveryKey,
        now_ms: i64,
        seed: u64,
    ) -> DeliveryOutcome {
        let attempts = match self.pending.get(key) {
            Some(entry) => entry.attempts,
            None => return DeliveryOutcome::Unknown,
        };
        self.total_rejected = self.total_rejected.saturating_add(1);
        if self.policy.should_dead_letter(attempts) {
            self.pending.remove(key);
            self.total_dead_lettered = self.total_dead_lettered.saturating_add(1);
            return DeliveryOutcome::DeadLetter { attempts };
        }
        let delay_ms = self.policy.delay_with_jitter(attempts, seed);
        let ready_at_ms = now_ms.saturating_add(delay_ms as i64);
        if let Some(entry) = self.pending.get_mut(key) {
            entry.ready_at_ms = ready_at_ms;
        }
        DeliveryOutcome::Redeliver {
            attempt: attempts,
            delay_ms,
            ready_at_ms,
        }
    }

    pub fn is_pending(&self, key: &DeliveryKey) -> bool {
        self.pending.contains_key(key)
    }

    /// Attempts made so far for `key`, or `None` when it is not pending.
    pub fn attempts_for(&self, key: &DeliveryKey) -> Option<u32> {
        self.pending.get(key).map(|entry| entry.attempts)
    }

    /// A copy of the pending entry for `key`, if one exists.
    pub fn pending_entry(&self, key: &DeliveryKey) -> Option<PendingDelivery> {
        self.pending.get(key).cloned()
    }

    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Every pending key, in sorted order.
    pub fn pending_keys(&self) -> Vec<DeliveryKey> {
        self.pending.keys().cloned().collect()
    }

    /// Pending keys currently held by `member_id`, in sorted order.
    pub fn pending_for_member(&self, member_id: &str) -> Vec<DeliveryKey> {
        self.pending
            .values()
            .filter(|entry| entry.member_id == member_id)
            .map(|entry| entry.key.clone())
            .collect()
    }

    /// Pending keys with no current holder, in sorted order. These are
    /// typically leftovers from a member that went away.
    pub fn unassigned(&self) -> Vec<DeliveryKey> {
        self.pending_for_member("")
    }

    /// Keys whose retry wait has elapsed by `now_ms` and that still have
    /// attempt budget left, in sorted order.
    ///
    /// A freshly registered delivery is ready at its delivery time, so
    /// callers that only want *re*deliveries should settle or re-register
    /// entries promptly, or filter on `attempts_for` being above one.
    pub fn ready_for_redelivery(&self, now_ms: i64) -> Vec<DeliveryKey> {
        self.pending
            .values()
            .filter(|entry| entry.ready_at_ms <= now_ms)
            .filter(|entry| !self.policy.should_dead_letter(entry.attempts))
            .map(|entry| entry.key.clone())
            .collect()
    }

    /// The earliest ready time among pending entries, if any. A caller
    /// running a timer loop can sleep until this instant.
    pub fn next_ready_at_ms(&self) -> Option<i64> {
        self.pending.values().map(|entry| entry.ready_at_ms).min()
    }

    /// Keys handed out more than `visibility_timeout_ms` ago without
    /// settlement, judged from the most recent hand-out.
    ///
    /// This is the safety net for consumers that vanish mid-delivery:
    /// once the timeout passes, the message can be offered again even
    /// though nobody explicitly rejected it. The boundary is strict:
    /// held for exactly the timeout is not yet expired.
    pub fn expired(&self, now_ms: i64, visibility_timeout_ms: i64) -> Vec<DeliveryKey> {
        self.pending
            .values()
            .filter(|entry| now_ms.saturating_sub(entry.last_delivered_ms) > visibility_timeout_ms)
            .map(|entry| entry.key.clone())
            .collect()
    }

    /// Releases everything held by `member_id`, for when that member
    /// leaves. Its deliveries become ready immediately and lose their
    /// holder assignment, so another member can pick them up without
    /// waiting out a retry delay. Returns the released keys, sorted.
    /// Attempt counts are preserved: a departing member does not reset
    /// a message's failure history.
    pub fn release_member(&mut self, member_id: &str, now_ms: i64) -> Vec<DeliveryKey> {
        let mut released = Vec::new();
        for entry in self.pending.values_mut() {
            if entry.member_id == member_id {
                entry.member_id = String::new();
                entry.ready_at_ms = now_ms;
                released.push(entry.key.clone());
            }
        }
        released.sort();
        released
    }

    /// Drops every pending entry. Cumulative counters are kept, so
    /// statistics still describe the tracker's whole history.
    pub fn clear(&mut self) {
        self.pending.clear();
    }

    pub fn stats(&self) -> DeliveryStats {
        DeliveryStats {
            pending: self.pending.len(),
            total_registered: self.total_registered,
            total_acknowledged: self.total_acknowledged,
            total_rejected: self.total_rejected,
            total_dead_lettered: self.total_dead_lettered,
        }
    }
}

impl Default for DeliveryTracker {
    fn default() -> Self {
        DeliveryTracker::with_default_policy()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(offset: u64) -> DeliveryKey {
        DeliveryKey::new("orders", 0, offset)
    }

    #[test]
    fn backoff_sequence_doubles_until_cap() {
        let policy = RetryPolicy::new(10, 100, 1_000);
        let delays: Vec<u64> = (1..=7).map(|a| policy.delay_for_attempt(a)).collect();
        assert_eq!(delays, vec![100, 200, 400, 800, 1_000, 1_000, 1_000]);
    }

    #[test]
    fn backoff_huge_attempt_stays_capped() {
        let policy = RetryPolicy::default();
        assert_eq!(policy.delay_for_attempt(1_000), 60_000);
        assert_eq!(policy.delay_for_attempt(u32::MAX), 60_000);
    }

    #[test]
    fn fixed_policy_never_grows() {
        let policy = RetryPolicy::fixed(4, 300);
        for attempt in 1..=4 {
            assert_eq!(policy.delay_for_attempt(attempt), 300);
        }
        assert_eq!(policy.total_backoff_ms(), 900);
    }

    #[test]
    fn fractional_multiplier_rounds() {
        let policy = RetryPolicy::with_multiplier(5, 100, 10_000, 1.5);
        assert_eq!(policy.delay_for_attempt(1), 100);
        assert_eq!(policy.delay_for_attempt(2), 150);
        assert_eq!(policy.delay_for_attempt(3), 225);
        assert_eq!(policy.delay_for_attempt(4), 338);
    }

    #[test]
    fn zero_base_delay_stays_zero() {
        let policy = RetryPolicy::no_retry();
        assert_eq!(policy.delay_for_attempt(1), 0);
        assert_eq!(policy.delay_with_jitter(1, 42), 0);
        assert!(policy.should_dead_letter(1));
    }

    #[test]
    fn validate_rejects_bad_policies() {
        assert!(RetryPolicy::new(0, 100, 1_000).validate().is_err());
        assert!(RetryPolicy::new(3, 1_000, 100).validate().is_err());
        assert!(RetryPolicy::with_multiplier(3, 100, 1_000, 0.0)
            .validate()
            .is_err());
        assert!(RetryPolicy::with_multiplier(3, 100, 1_000, -2.0)
            .validate()
            .is_err());
        assert!(RetryPolicy::with_multiplier(3, 100, 1_000, f64::NAN)
            .validate()
            .is_err());
        assert!(RetryPolicy::with_multiplier(3, 100, 1_000, f64::INFINITY)
            .validate()
            .is_err());
        assert!(RetryPolicy::new(3, 100, 100).validate().is_ok());
    }

    #[test]
    fn should_dead_letter_boundary() {
        let policy = RetryPolicy::new(3, 100, 1_000);
        assert!(!policy.should_dead_letter(0));
        assert!(!policy.should_dead_letter(2));
        assert!(policy.should_dead_letter(3));
        assert!(policy.should_dead_letter(4));
        assert_eq!(policy.attempts_remaining(1), 2);
        assert_eq!(policy.attempts_remaining(9), 0);
    }

    #[test]
    fn jitter_stays_within_a_quarter() {
        let policy = RetryPolicy::new(10, 1_000, 60_000);
        for seed in 0..500u64 {
            let jittered = policy.delay_with_jitter(3, seed);
            // Base delay for attempt 3 is 4000; jitter range is 3000..=5000.
            assert!(
                (3_000..=5_000).contains(&jittered),
                "seed {} gave {}",
                seed,
                jittered
            );
        }
    }

    #[test]
    fn jitter_is_deterministic_and_varies_by_seed() {
        let policy = RetryPolicy::default();
        assert_eq!(
            policy.delay_with_jitter(2, 7),
            policy.delay_with_jitter(2, 7)
        );
        let distinct: std::collections::BTreeSet<u64> =
            (0..50u64).map(|s| policy.delay_with_jitter(2, s)).collect();
        assert!(distinct.len() > 10, "jitter should spread values out");
    }

    #[test]
    fn register_then_acknowledge() {
        let mut tracker = DeliveryTracker::with_default_policy();
        assert_eq!(tracker.register(key(1), "member-1", 1_000), 1);
        assert!(tracker.is_pending(&key(1)));
        assert_eq!(tracker.attempts_for(&key(1)), Some(1));
        assert_eq!(tracker.pending_count(), 1);
        assert_eq!(tracker.acknowledge(&key(1)), DeliveryOutcome::Acknowledged);
        assert!(!tracker.is_pending(&key(1)));
        assert_eq!(tracker.attempts_for(&key(1)), None);
        assert_eq!(tracker.pending_count(), 0);
    }

    #[test]
    fn unknown_keys_settle_as_unknown() {
        let mut tracker = DeliveryTracker::with_default_policy();
        assert_eq!(tracker.acknowledge(&key(9)), DeliveryOutcome::Unknown);
        assert_eq!(tracker.reject(&key(9), 0), DeliveryOutcome::Unknown);
        assert_eq!(
            tracker.reject_with_jitter(&key(9), 0, 1),
            DeliveryOutcome::Unknown
        );
        // Double acknowledgement: the second one is unknown.
        tracker.register(key(1), "member-1", 0);
        assert_eq!(tracker.acknowledge(&key(1)), DeliveryOutcome::Acknowledged);
        assert_eq!(tracker.acknowledge(&key(1)), DeliveryOutcome::Unknown);
        let stats = tracker.stats();
        assert_eq!(stats.total_acknowledged, 1);
        assert_eq!(stats.total_rejected, 0);
    }

    #[test]
    fn reject_schedules_redelivery_with_growing_delay() {
        let mut tracker = DeliveryTracker::new(RetryPolicy::new(5, 100, 10_000));
        tracker.register(key(1), "member-1", 0);
        let first = tracker.reject(&key(1), 0);
        assert_eq!(
            first,
            DeliveryOutcome::Redeliver {
                attempt: 1,
                delay_ms: 100,
                ready_at_ms: 100
            }
        );
        // Still pending while waiting out the delay.
        assert!(tracker.is_pending(&key(1)));
        assert_eq!(tracker.register(key(1), "member-1", 100), 2);
        let second = tracker.reject(&key(1), 100);
        assert_eq!(
            second,
            DeliveryOutcome::Redeliver {
                attempt: 2,
                delay_ms: 200,
                ready_at_ms: 300
            }
        );
    }

    #[test]
    fn reject_until_dead_letter() {
        let mut tracker = DeliveryTracker::new(RetryPolicy::new(3, 100, 10_000));
        tracker.register(key(1), "member-1", 0);
        assert!(matches!(
            tracker.reject(&key(1), 0),
            DeliveryOutcome::Redeliver { attempt: 1, .. }
        ));
        tracker.register(key(1), "member-1", 100);
        assert!(matches!(
            tracker.reject(&key(1), 100),
            DeliveryOutcome::Redeliver { attempt: 2, .. }
        ));
        tracker.register(key(1), "member-2", 300);
        assert_eq!(
            tracker.reject(&key(1), 300),
            DeliveryOutcome::DeadLetter { attempts: 3 }
        );
        assert!(!tracker.is_pending(&key(1)));
        assert_eq!(tracker.stats().total_dead_lettered, 1);
        assert_eq!(tracker.stats().total_rejected, 3);
    }

    #[test]
    fn no_retry_policy_dead_letters_on_first_reject() {
        let mut tracker = DeliveryTracker::new(RetryPolicy::no_retry());
        tracker.register(key(1), "member-1", 0);
        assert_eq!(
            tracker.reject(&key(1), 0),
            DeliveryOutcome::DeadLetter { attempts: 1 }
        );
    }

    #[test]
    fn reregister_increments_attempts_and_moves_holder() {
        let mut tracker = DeliveryTracker::with_default_policy();
        assert_eq!(tracker.register(key(1), "member-1", 100), 1);
        assert_eq!(tracker.register(key(1), "member-2", 250), 2);
        assert_eq!(tracker.register(key(1), "member-2", 400), 3);
        let entry = tracker.pending_entry(&key(1)).expect("entry exists");
        assert_eq!(entry.attempts, 3);
        assert_eq!(entry.first_delivered_ms, 100);
        assert_eq!(entry.last_delivered_ms, 400);
        assert_eq!(entry.ready_at_ms, 400);
        assert_eq!(entry.member_id, "member-2");
        assert_eq!(entry.age_ms(1_000), 900);
        assert_eq!(entry.idle_ms(1_000), 600);
        assert_eq!(tracker.pending_for_member("member-1"), Vec::new());
        assert_eq!(tracker.pending_for_member("member-2"), vec![key(1)]);
    }

    #[test]
    fn ready_for_redelivery_respects_timing() {
        let mut tracker = DeliveryTracker::new(RetryPolicy::new(5, 1_000, 60_000));
        tracker.register(key(1), "member-1", 0);
        tracker.register(key(2), "member-1", 0);
        tracker.reject(&key(1), 0); // ready again at 1000
        tracker.reject(&key(2), 500); // ready again at 1500
        assert!(tracker.ready_for_redelivery(999).is_empty());
        assert_eq!(tracker.ready_for_redelivery(1_000), vec![key(1)]);
        assert_eq!(tracker.ready_for_redelivery(1_500), vec![key(1), key(2)]);
        assert_eq!(tracker.next_ready_at_ms(), Some(1_000));
    }

    #[test]
    fn ready_list_is_sorted_regardless_of_insertion_order() {
        let mut tracker = DeliveryTracker::with_default_policy();
        tracker.register(DeliveryKey::new("beta", 0, 5), "member-1", 0);
        tracker.register(DeliveryKey::new("alpha", 1, 9), "member-1", 0);
        tracker.register(DeliveryKey::new("alpha", 0, 3), "member-1", 0);
        assert_eq!(
            tracker.pending_keys(),
            vec![
                DeliveryKey::new("alpha", 0, 3),
                DeliveryKey::new("alpha", 1, 9),
                DeliveryKey::new("beta", 0, 5),
            ]
        );
    }

    #[test]
    fn visibility_expiry_uses_last_delivery() {
        let mut tracker = DeliveryTracker::with_default_policy();
        tracker.register(key(1), "member-1", 0);
        tracker.register(key(2), "member-1", 5_000);
        // At t=10000 with a 10000ms timeout, key 1 has been held for
        // exactly the timeout and is not yet expired.
        assert!(tracker.expired(10_000, 10_000).is_empty());
        assert_eq!(tracker.expired(10_001, 10_000), vec![key(1)]);
        assert_eq!(tracker.expired(15_001, 10_000), vec![key(1), key(2)]);
        // Re-registering refreshes the visibility clock.
        tracker.register(key(1), "member-2", 12_000);
        assert_eq!(tracker.expired(15_001, 10_000), vec![key(2)]);
    }

    #[test]
    fn release_member_makes_deliveries_ready_and_unassigned() {
        let mut tracker = DeliveryTracker::new(RetryPolicy::new(5, 60_000, 60_000));
        tracker.register(key(1), "member-1", 0);
        tracker.register(key(2), "member-1", 0);
        tracker.register(key(3), "member-2", 0);
        tracker.reject(&key(1), 0); // would wait a full minute
        let released = tracker.release_member("member-1", 2_000);
        assert_eq!(released, vec![key(1), key(2)]);
        assert_eq!(tracker.unassigned(), vec![key(1), key(2)]);
        assert_eq!(tracker.pending_for_member("member-2"), vec![key(3)]);
        // Released entries are ready right away despite the long delay.
        assert!(tracker.ready_for_redelivery(2_000).contains(&key(1)));
        // Attempt history survives the release.
        assert_eq!(tracker.attempts_for(&key(1)), Some(1));
        // Releasing an absent member releases nothing.
        assert!(tracker.release_member("member-9", 3_000).is_empty());
    }

    #[test]
    fn stats_counters_track_every_path() {
        let mut tracker = DeliveryTracker::new(RetryPolicy::new(2, 100, 1_000));
        tracker.register(key(1), "member-1", 0);
        tracker.register(key(2), "member-1", 0);
        tracker.register(key(3), "member-1", 0);
        tracker.acknowledge(&key(1));
        tracker.reject(&key(2), 0);
        tracker.register(key(2), "member-1", 100);
        tracker.reject(&key(2), 100); // dead letter
        let stats = tracker.stats();
        assert_eq!(stats.pending, 1);
        assert_eq!(stats.total_registered, 4);
        assert_eq!(stats.total_acknowledged, 1);
        assert_eq!(stats.total_rejected, 2);
        assert_eq!(stats.total_dead_lettered, 1);
        assert_eq!(stats.total_settled(), 2);
    }

    #[test]
    fn clear_drops_pending_but_keeps_counters() {
        let mut tracker = DeliveryTracker::with_default_policy();
        tracker.register(key(1), "member-1", 0);
        tracker.acknowledge(&key(1));
        tracker.register(key(2), "member-1", 0);
        tracker.clear();
        assert!(tracker.is_empty());
        assert_eq!(tracker.pending_count(), 0);
        assert_eq!(tracker.next_ready_at_ms(), None);
        assert_eq!(tracker.stats().total_registered, 2);
        assert_eq!(tracker.stats().total_acknowledged, 1);
    }

    #[test]
    fn reject_with_jitter_schedules_within_bounds() {
        let mut tracker = DeliveryTracker::new(RetryPolicy::new(5, 1_000, 60_000));
        tracker.register(key(1), "member-1", 10_000);
        match tracker.reject_with_jitter(&key(1), 10_000, 123) {
            DeliveryOutcome::Redeliver {
                attempt,
                delay_ms,
                ready_at_ms,
            } => {
                assert_eq!(attempt, 1);
                assert!((750..=1_250).contains(&delay_ms));
                assert_eq!(ready_at_ms, 10_000 + delay_ms as i64);
            }
            other => panic!("expected redeliver, got {:?}", other),
        }
    }

    #[test]
    fn key_ordering_and_display() {
        let a = DeliveryKey::new("orders", 0, 10);
        let b = DeliveryKey::new("orders", 1, 0);
        let c = DeliveryKey::new("payments", 0, 0);
        assert!(a < b && b < c);
        assert_eq!(a.to_string(), "orders[0]@10");
    }

    #[test]
    fn exhausted_entries_are_not_offered_for_redelivery() {
        // With a policy swapped in after registration, an entry can hold
        // more attempts than the new budget allows; it must not be
        // offered again, and rejecting it dead-letters immediately.
        let mut tracker = DeliveryTracker::new(RetryPolicy::new(10, 0, 0));
        tracker.register(key(1), "member-1", 0);
        tracker.register(key(1), "member-1", 0);
        tracker.register(key(1), "member-1", 0);
        tracker.set_policy(RetryPolicy::new(3, 100, 1_000));
        assert!(tracker.ready_for_redelivery(1_000_000).is_empty());
        assert_eq!(
            tracker.reject(&key(1), 0),
            DeliveryOutcome::DeadLetter { attempts: 3 }
        );
    }
}
