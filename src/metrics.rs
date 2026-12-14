//! Thread-safe broker metrics: counters, gauges, a request-latency
//! histogram, point-in-time snapshots, and small formatting helpers.
//!
//! [`Metrics`] is meant to be shared behind an `Arc` and updated from
//! many connection-handling threads at once. Every counter is an
//! atomic, so recording an event never takes a lock and never blocks.
//! Readers call [`Metrics::snapshot`] to copy the current values into a
//! plain [`MetricsSnapshot`] that can be rendered as `key=value` lines
//! or as a human-readable table.
//!
//! The snapshot is not taken under a lock, so individual fields may
//! reflect instants a few nanoseconds apart. That is fine for
//! operational reporting: counters only move forward, and gauges are
//! approximate by nature.
//!
//! [`RateMeter`] is a separate, single-threaded sliding-window rate
//! tracker with injected time, which makes it deterministic in tests
//! and usable for per-topic or per-connection throughput estimates.
//!
//! This module has no dependencies beyond the standard library and does
//! not depend on any sibling module.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Instant;

/// Upper bounds, in milliseconds, of the finite latency buckets.
///
/// A recorded latency lands in the first bucket whose bound is greater
/// than or equal to it; anything above the last bound lands in an
/// additional overflow bucket. There are therefore
/// `LATENCY_BUCKET_BOUNDS_MS.len() + 1` buckets in total.
pub const LATENCY_BUCKET_BOUNDS_MS: [u64; 11] =
    [1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000];

/// Number of latency buckets, including the overflow bucket.
const LATENCY_BUCKET_COUNT: usize = LATENCY_BUCKET_BOUNDS_MS.len() + 1;

/// Live broker metrics, safe to update from many threads at once.
///
/// Counters start at zero and only increase. `connections_active` and
/// `bytes_stored` are gauges: they move up and down with current state.
#[derive(Debug)]
pub struct Metrics {
    started_at: Instant,
    connections_opened: AtomicU64,
    connections_active: AtomicI64,
    requests_total: AtomicU64,
    requests_failed: AtomicU64,
    messages_produced: AtomicU64,
    bytes_produced: AtomicU64,
    messages_fetched: AtomicU64,
    bytes_fetched: AtomicU64,
    commits_total: AtomicU64,
    dead_lettered_total: AtomicU64,
    redeliveries_total: AtomicU64,
    segments_rolled: AtomicU64,
    retention_deleted_segments: AtomicU64,
    bytes_stored: AtomicI64,
    latency_buckets: [AtomicU64; LATENCY_BUCKET_COUNT],
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics::new()
    }
}

impl Metrics {
    /// Creates zeroed metrics and starts the uptime clock.
    pub fn new() -> Self {
        Metrics {
            started_at: Instant::now(),
            connections_opened: AtomicU64::new(0),
            connections_active: AtomicI64::new(0),
            requests_total: AtomicU64::new(0),
            requests_failed: AtomicU64::new(0),
            messages_produced: AtomicU64::new(0),
            bytes_produced: AtomicU64::new(0),
            messages_fetched: AtomicU64::new(0),
            bytes_fetched: AtomicU64::new(0),
            commits_total: AtomicU64::new(0),
            dead_lettered_total: AtomicU64::new(0),
            redeliveries_total: AtomicU64::new(0),
            segments_rolled: AtomicU64::new(0),
            retention_deleted_segments: AtomicU64::new(0),
            bytes_stored: AtomicI64::new(0),
            latency_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    /// Records a newly accepted client connection.
    pub fn connection_opened(&self) {
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        self.connections_active.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a client connection going away. The active gauge is
    /// allowed to go negative if callers close more connections than
    /// they opened, which makes accounting mistakes visible instead of
    /// silently hiding them.
    pub fn connection_closed(&self) {
        self.connections_active.fetch_sub(1, Ordering::Relaxed);
    }

    /// Records one successfully handled request.
    pub fn request_ok(&self) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Records one failed request. Failed requests also count toward
    /// the total, so `requests_failed <= requests_total` always holds
    /// for events recorded through these two methods.
    pub fn request_failed(&self) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
        self.requests_failed.fetch_add(1, Ordering::Relaxed);
    }

    /// Records one produced message of `bytes` payload bytes.
    pub fn record_produced(&self, bytes: u64) {
        self.messages_produced.fetch_add(1, Ordering::Relaxed);
        self.bytes_produced.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Records a fetch that returned `messages` messages totalling
    /// `bytes` payload bytes.
    pub fn record_fetched(&self, messages: u64, bytes: u64) {
        self.messages_fetched.fetch_add(messages, Ordering::Relaxed);
        self.bytes_fetched.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Records one consumer offset commit.
    pub fn record_commit(&self) {
        self.commits_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Records one message moved to a dead-letter topic.
    pub fn record_dead_letter(&self) {
        self.dead_lettered_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Records one message scheduled for redelivery.
    pub fn record_redelivery(&self) {
        self.redeliveries_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Records one segment file roll.
    pub fn record_segment_roll(&self) {
        self.segments_rolled.fetch_add(1, Ordering::Relaxed);
    }

    /// Records `count` segment files removed by a retention sweep.
    pub fn record_retention_delete(&self, count: u64) {
        self.retention_deleted_segments
            .fetch_add(count, Ordering::Relaxed);
    }

    /// Sets the stored-bytes gauge to an absolute value, for example
    /// after scanning the data directory at startup.
    pub fn set_bytes_stored(&self, bytes: u64) {
        let clamped = i64::try_from(bytes).unwrap_or(i64::MAX);
        self.bytes_stored.store(clamped, Ordering::Relaxed);
    }

    /// Adjusts the stored-bytes gauge by a signed delta, for example
    /// `+record_len` on append and `-segment_len` on retention delete.
    pub fn add_bytes_stored(&self, delta: i64) {
        self.bytes_stored.fetch_add(delta, Ordering::Relaxed);
    }

    /// Records one request latency in the histogram. The sample lands
    /// in the first bucket whose bound is at least `ms`, or in the
    /// overflow bucket when it exceeds every bound.
    pub fn record_request_latency_ms(&self, ms: u64) {
        let index = LATENCY_BUCKET_BOUNDS_MS
            .iter()
            .position(|&bound| ms <= bound)
            .unwrap_or(LATENCY_BUCKET_BOUNDS_MS.len());
        self.latency_buckets[index].fetch_add(1, Ordering::Relaxed);
    }

    /// Approximate latency percentile, in milliseconds, estimated from
    /// the histogram buckets.
    ///
    /// `percentile` is clamped to `0.0..=100.0`. The result is the
    /// upper bound of the bucket containing the requested rank, so it
    /// is an over-estimate by at most one bucket width. Samples in the
    /// overflow bucket report the largest finite bound (5000), meaning
    /// "5000 or more". Returns 0 when no samples have been recorded.
    pub fn latency_percentile_ms(&self, percentile: f64) -> u64 {
        let counts: Vec<u64> = self
            .latency_buckets
            .iter()
            .map(|bucket| bucket.load(Ordering::Relaxed))
            .collect();
        percentile_from_buckets(&counts, percentile)
    }

    /// Total number of latency samples recorded so far.
    pub fn latency_sample_count(&self) -> u64 {
        self.latency_buckets
            .iter()
            .map(|bucket| bucket.load(Ordering::Relaxed))
            .sum()
    }

    /// Milliseconds since these metrics were created.
    pub fn uptime_ms(&self) -> u64 {
        u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Copies every counter and gauge into a plain snapshot value.
    pub fn snapshot(&self) -> MetricsSnapshot {
        let mut latency_buckets = Vec::with_capacity(LATENCY_BUCKET_COUNT);
        for (index, bucket) in self.latency_buckets.iter().enumerate() {
            let bound = LATENCY_BUCKET_BOUNDS_MS
                .get(index)
                .copied()
                .unwrap_or(u64::MAX);
            latency_buckets.push((bound, bucket.load(Ordering::Relaxed)));
        }
        MetricsSnapshot {
            connections_opened: self.connections_opened.load(Ordering::Relaxed),
            connections_active: self.connections_active.load(Ordering::Relaxed),
            requests_total: self.requests_total.load(Ordering::Relaxed),
            requests_failed: self.requests_failed.load(Ordering::Relaxed),
            messages_produced: self.messages_produced.load(Ordering::Relaxed),
            bytes_produced: self.bytes_produced.load(Ordering::Relaxed),
            messages_fetched: self.messages_fetched.load(Ordering::Relaxed),
            bytes_fetched: self.bytes_fetched.load(Ordering::Relaxed),
            commits_total: self.commits_total.load(Ordering::Relaxed),
            dead_lettered_total: self.dead_lettered_total.load(Ordering::Relaxed),
            redeliveries_total: self.redeliveries_total.load(Ordering::Relaxed),
            segments_rolled: self.segments_rolled.load(Ordering::Relaxed),
            retention_deleted_segments: self
                .retention_deleted_segments
                .load(Ordering::Relaxed),
            bytes_stored: self
                .bytes_stored
                .load(Ordering::Relaxed)
                .max(0) as u64,
            uptime_ms: self.uptime_ms(),
            latency_buckets,
        }
    }
}

/// Shared percentile estimate used by both the live histogram and
/// snapshots. `counts` is indexed exactly like the bucket bounds, with
/// the overflow bucket last.
fn percentile_from_buckets(counts: &[u64], percentile: f64) -> u64 {
    let total: u64 = counts.iter().sum();
    if total == 0 || percentile.is_nan() {
        return 0;
    }
    let clamped = percentile.clamp(0.0, 100.0);
    // Rank of the sample we are looking for, 1-based. The ceiling makes
    // p50 of 10 samples the 5th, and any positive percentile of a
    // single sample that sample itself.
    let rank = ((clamped / 100.0) * total as f64).ceil() as u64;
    let rank = rank.clamp(1, total);
    let mut cumulative = 0u64;
    for (index, &count) in counts.iter().enumerate() {
        cumulative += count;
        if cumulative >= rank {
            return LATENCY_BUCKET_BOUNDS_MS
                .get(index)
                .copied()
                .unwrap_or(*LATENCY_BUCKET_BOUNDS_MS.last().unwrap());
        }
    }
    *LATENCY_BUCKET_BOUNDS_MS.last().unwrap()
}

/// A point-in-time copy of every metric.
///
/// `latency_buckets` holds `(bound_ms, count)` pairs in ascending
/// bound order; the final pair has bound `u64::MAX`, representing the
/// overflow bucket for latencies above 5000 ms. `bytes_stored` is
/// clamped at zero even if the live gauge briefly went negative.
#[derive(Clone, Debug, PartialEq)]
pub struct MetricsSnapshot {
    /// Connections accepted since startup.
    pub connections_opened: u64,
    /// Connections open right now.
    pub connections_active: i64,
    /// Requests handled, successful and failed.
    pub requests_total: u64,
    /// Requests that failed.
    pub requests_failed: u64,
    /// Messages appended by producers.
    pub messages_produced: u64,
    /// Payload bytes appended by producers.
    pub bytes_produced: u64,
    /// Messages returned to consumers.
    pub messages_fetched: u64,
    /// Payload bytes returned to consumers.
    pub bytes_fetched: u64,
    /// Consumer offset commits.
    pub commits_total: u64,
    /// Messages moved to dead-letter topics.
    pub dead_lettered_total: u64,
    /// Messages scheduled for redelivery.
    pub redeliveries_total: u64,
    /// Segment files rolled.
    pub segments_rolled: u64,
    /// Segment files removed by retention sweeps.
    pub retention_deleted_segments: u64,
    /// Bytes currently held in segment files.
    pub bytes_stored: u64,
    /// Milliseconds since the metrics were created.
    pub uptime_ms: u64,
    /// Latency histogram as `(bound_ms, count)` pairs; see the type
    /// documentation for the overflow bucket convention.
    pub latency_buckets: Vec<(u64, u64)>,
}

impl MetricsSnapshot {
    /// Average produced messages per second over the whole uptime.
    /// Returns 0 when uptime is still zero, avoiding a divide-by-zero
    /// spike in the first millisecond after startup.
    pub fn messages_per_second(&self) -> f64 {
        if self.uptime_ms == 0 {
            return 0.0;
        }
        self.messages_produced as f64 / (self.uptime_ms as f64 / 1000.0)
    }

    /// Average produced payload bytes per second over the whole uptime.
    pub fn bytes_per_second(&self) -> f64 {
        if self.uptime_ms == 0 {
            return 0.0;
        }
        self.bytes_produced as f64 / (self.uptime_ms as f64 / 1000.0)
    }

    /// Requests that succeeded: total minus failed, saturating at zero
    /// for hand-built snapshots with inconsistent values.
    pub fn requests_succeeded(&self) -> u64 {
        self.requests_total.saturating_sub(self.requests_failed)
    }

    /// Fraction of requests that failed, in `0.0..=1.0`. Zero when no
    /// requests have been handled yet.
    pub fn request_failure_ratio(&self) -> f64 {
        if self.requests_total == 0 {
            return 0.0;
        }
        self.requests_failed as f64 / self.requests_total as f64
    }

    /// Approximate latency percentile from the snapshot buckets, with
    /// the same semantics as [`Metrics::latency_percentile_ms`].
    pub fn latency_percentile_ms(&self, percentile: f64) -> u64 {
        let counts: Vec<u64> = self.latency_buckets.iter().map(|&(_, c)| c).collect();
        percentile_from_buckets(&counts, percentile)
    }

    /// Renders the snapshot as stable `key=value` lines, one per line,
    /// in a fixed order suitable for scraping or diffing. Latency
    /// buckets appear as `latency_le_<bound>ms` lines plus a final
    /// `latency_over_5000ms` line for the overflow bucket.
    pub fn render_text(&self) -> String {
        let pairs: [(&str, String); 17] = [
            ("connections_opened", self.connections_opened.to_string()),
            ("connections_active", self.connections_active.to_string()),
            ("requests_total", self.requests_total.to_string()),
            ("requests_failed", self.requests_failed.to_string()),
            ("messages_produced", self.messages_produced.to_string()),
            ("bytes_produced", self.bytes_produced.to_string()),
            ("messages_fetched", self.messages_fetched.to_string()),
            ("bytes_fetched", self.bytes_fetched.to_string()),
            ("commits_total", self.commits_total.to_string()),
            ("dead_lettered_total", self.dead_lettered_total.to_string()),
            ("redeliveries_total", self.redeliveries_total.to_string()),
            ("segments_rolled", self.segments_rolled.to_string()),
            ("retention_deleted_segments", self.retention_deleted_segments.to_string()),
            ("bytes_stored", self.bytes_stored.to_string()),
            ("uptime_ms", self.uptime_ms.to_string()),
            ("messages_per_second", format!("{:.2}", self.messages_per_second())),
            ("bytes_per_second", format!("{:.2}", self.bytes_per_second())),
        ];
        let mut out = String::new();
        for (key, value) in pairs {
            out.push_str(&format!("{key}={value}\n"));
        }
        for &(bound, count) in &self.latency_buckets {
            if bound == u64::MAX {
                out.push_str(&format!("latency_over_5000ms={count}\n"));
            } else {
                out.push_str(&format!("latency_le_{bound}ms={count}\n"));
            }
        }
        out
    }

    /// Renders the snapshot as an aligned two-column table for humans,
    /// with thousands separators, friendly byte sizes, and a readable
    /// uptime. Labels are padded to a common width so values line up.
    pub fn render_table(&self) -> String {
        let rows: Vec<(&str, String)> = vec![
            ("uptime", format_duration_ms(self.uptime_ms)),
            ("connections opened", format_count(self.connections_opened)),
            (
                "connections active",
                format_signed_count(self.connections_active),
            ),
            ("requests total", format_count(self.requests_total)),
            ("requests failed", format_count(self.requests_failed)),
            ("messages produced", format_count(self.messages_produced)),
            ("bytes produced", format_bytes(self.bytes_produced)),
            ("messages fetched", format_count(self.messages_fetched)),
            ("bytes fetched", format_bytes(self.bytes_fetched)),
            ("commits", format_count(self.commits_total)),
            ("dead-lettered", format_count(self.dead_lettered_total)),
            ("redeliveries", format_count(self.redeliveries_total)),
            ("segments rolled", format_count(self.segments_rolled)),
            (
                "segments deleted by retention",
                format_count(self.retention_deleted_segments),
            ),
            ("bytes stored", format_bytes(self.bytes_stored)),
            (
                "produced rate",
                format!("{:.1} msg/s", self.messages_per_second()),
            ),
            (
                "produced byte rate",
                format!("{}/s", format_bytes(self.bytes_per_second() as u64)),
            ),
            (
                "request latency p50",
                format!("{} ms", self.latency_percentile_ms(50.0)),
            ),
            (
                "request latency p95",
                format!("{} ms", self.latency_percentile_ms(95.0)),
            ),
            (
                "request latency p99",
                format!("{} ms", self.latency_percentile_ms(99.0)),
            ),
        ];
        let width = rows.iter().map(|(label, _)| label.len()).max().unwrap_or(0);
        let mut out = String::new();
        for (label, value) in rows {
            out.push_str(&format!("{label:<width$}  {value}\n"));
        }
        out
    }
}

/// One per-second slot in a [`RateMeter`] window.
#[derive(Clone, Copy, Debug)]
struct RateBucket {
    /// The epoch second this slot currently holds, if any.
    second: Option<i64>,
    /// Events recorded during that second.
    count: u64,
}

/// Sliding-window event rate over the last `window_seconds` seconds.
///
/// Events are tallied into one bucket per second. Time is injected by
/// the caller as milliseconds, so behaviour is fully deterministic and
/// testable without sleeping. The window covers the most recent
/// `window_seconds` whole seconds including the current one: at time
/// `now_ms`, buckets for seconds in
/// `(now_second - window_seconds, now_second]` count toward the rate,
/// and the rate divides by the full window length even shortly after
/// the meter is created.
#[derive(Clone, Debug)]
pub struct RateMeter {
    buckets: Vec<RateBucket>,
    total_recorded: u64,
}

impl RateMeter {
    /// Creates a meter covering the last `window_seconds` seconds. A
    /// window of zero is treated as one second.
    pub fn new(window_seconds: usize) -> Self {
        let window = window_seconds.max(1);
        RateMeter {
            buckets: vec![
                RateBucket {
                    second: None,
                    count: 0
                };
                window
            ],
            total_recorded: 0,
        }
    }

    /// Length of the sliding window, in seconds.
    pub fn window_seconds(&self) -> usize {
        self.buckets.len()
    }

    /// Records `count` events at time `now_ms`.
    ///
    /// Events timestamped more than a full window behind the newest
    /// bucket already in the ring are too old to affect any future
    /// rate; they still count toward [`RateMeter::total`].
    pub fn record(&mut self, count: u64, now_ms: i64) {
        self.total_recorded = self.total_recorded.saturating_add(count);
        let second = now_ms.div_euclid(1000);
        let window = self.buckets.len() as i64;
        let index = second.rem_euclid(window) as usize;
        let bucket = &mut self.buckets[index];
        match bucket.second {
            Some(existing) if existing == second => {
                bucket.count = bucket.count.saturating_add(count);
            }
            Some(existing) if existing > second => {
                // The slot already holds a newer second a whole number
                // of windows ahead, so this event is outside the
                // window and must not overwrite it.
            }
            _ => {
                bucket.second = Some(second);
                bucket.count = count;
            }
        }
    }

    /// Events recorded inside the window ending at `now_ms`.
    pub fn window_total(&self, now_ms: i64) -> u64 {
        let now_second = now_ms.div_euclid(1000);
        let window = self.buckets.len() as i64;
        self.buckets
            .iter()
            .filter(|bucket| match bucket.second {
                Some(second) => second > now_second - window && second <= now_second,
                None => false,
            })
            .map(|bucket| bucket.count)
            .sum()
    }

    /// Average events per second over the window ending at `now_ms`.
    pub fn rate_per_second(&self, now_ms: i64) -> f64 {
        self.window_total(now_ms) as f64 / self.buckets.len() as f64
    }

    /// Total events ever recorded into this meter, including ones that
    /// have since aged out of the window.
    pub fn total(&self) -> u64 {
        self.total_recorded
    }

    /// Clears every bucket and the cumulative total.
    pub fn reset(&mut self) {
        for bucket in &mut self.buckets {
            bucket.second = None;
            bucket.count = 0;
        }
        self.total_recorded = 0;
    }
}

/// Formats a byte count with binary units and one decimal place above
/// the byte range: `512 B`, `1.5 KiB`, `3.2 MiB`, `1.0 GiB`.
pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

/// Formats a count with thousands separators: `0`, `999`, `1,234`,
/// `1,234,567`.
pub fn format_count(count: u64) -> String {
    let digits = count.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, ch) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

/// Signed counterpart of [`format_count`], used for gauges that can go
/// negative.
fn format_signed_count(value: i64) -> String {
    if value < 0 {
        format!("-{}", format_count(value.unsigned_abs()))
    } else {
        format_count(value as u64)
    }
}

/// Formats a millisecond duration compactly: `0s`, `250ms`, `45s`,
/// `2m 3s`, `2h 3m 4s`, `1d 2h 3m 4s`. Leading zero units are omitted,
/// interior zero units are kept, and any sub-second remainder is shown
/// only when the whole duration is under one second.
pub fn format_duration_ms(ms: u64) -> String {
    if ms < 1000 {
        if ms == 0 {
            return "0s".to_string();
        }
        return format!("{ms}ms");
    }
    let total_seconds = ms / 1000;
    let seconds = total_seconds % 60;
    let minutes = (total_seconds / 60) % 60;
    let hours = (total_seconds / 3600) % 24;
    let days = total_seconds / 86_400;
    if days > 0 {
        format!("{days}d {hours}h {minutes}m {seconds}s")
    } else if hours > 0 {
        format!("{hours}h {minutes}m {seconds}s")
    } else if minutes > 0 {
        format!("{minutes}m {seconds}s")
    } else {
        format!("{seconds}s")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn fresh_metrics_snapshot_is_zeroed() {
        let snapshot = Metrics::new().snapshot();
        assert_eq!(snapshot.connections_opened, 0);
        assert_eq!(snapshot.connections_active, 0);
        assert_eq!(snapshot.requests_total, 0);
        assert_eq!(snapshot.requests_failed, 0);
        assert_eq!(snapshot.messages_produced, 0);
        assert_eq!(snapshot.bytes_produced, 0);
        assert_eq!(snapshot.messages_fetched, 0);
        assert_eq!(snapshot.bytes_fetched, 0);
        assert_eq!(snapshot.commits_total, 0);
        assert_eq!(snapshot.dead_lettered_total, 0);
        assert_eq!(snapshot.redeliveries_total, 0);
        assert_eq!(snapshot.segments_rolled, 0);
        assert_eq!(snapshot.retention_deleted_segments, 0);
        assert_eq!(snapshot.bytes_stored, 0);
        assert_eq!(snapshot.latency_buckets.len(), 12);
        assert!(snapshot.latency_buckets.iter().all(|&(_, c)| c == 0));
        assert_eq!(snapshot.latency_buckets.last().unwrap().0, u64::MAX);
    }

    #[test]
    fn default_matches_new() {
        let snapshot = Metrics::default().snapshot();
        assert_eq!(snapshot.requests_total, 0);
        assert_eq!(snapshot.latency_buckets.len(), 12);
    }

    #[test]
    fn counters_and_gauges_track_events() {
        let metrics = Metrics::new();
        metrics.connection_opened();
        metrics.connection_opened();
        metrics.connection_opened();
        metrics.connection_closed();
        metrics.request_ok();
        metrics.request_ok();
        metrics.request_failed();
        metrics.record_produced(100);
        metrics.record_produced(250);
        metrics.record_fetched(3, 900);
        metrics.record_fetched(2, 100);
        metrics.record_commit();
        metrics.record_commit();
        metrics.record_dead_letter();
        metrics.record_redelivery();
        metrics.record_redelivery();
        metrics.record_redelivery();
        metrics.record_segment_roll();
        metrics.record_retention_delete(4);
        metrics.record_retention_delete(1);
        metrics.set_bytes_stored(10_000);
        metrics.add_bytes_stored(500);
        metrics.add_bytes_stored(-2_000);

        let s = metrics.snapshot();
        assert_eq!(s.connections_opened, 3);
        assert_eq!(s.connections_active, 2);
        assert_eq!(s.requests_total, 3);
        assert_eq!(s.requests_failed, 1);
        assert_eq!(s.requests_succeeded(), 2);
        assert!((s.request_failure_ratio() - 1.0 / 3.0).abs() < 1e-9);
        assert_eq!(s.messages_produced, 2);
        assert_eq!(s.bytes_produced, 350);
        assert_eq!(s.messages_fetched, 5);
        assert_eq!(s.bytes_fetched, 1_000);
        assert_eq!(s.commits_total, 2);
        assert_eq!(s.dead_lettered_total, 1);
        assert_eq!(s.redeliveries_total, 3);
        assert_eq!(s.segments_rolled, 1);
        assert_eq!(s.retention_deleted_segments, 5);
        assert_eq!(s.bytes_stored, 8_500);
    }

    #[test]
    fn gauges_can_be_corrected_and_clamped_in_snapshot() {
        let metrics = Metrics::new();
        metrics.connection_closed();
        metrics.add_bytes_stored(-50);
        let s = metrics.snapshot();
        // The connection gauge shows the accounting mistake, while the
        // stored-bytes gauge is clamped at zero for reporting.
        assert_eq!(s.connections_active, -1);
        assert_eq!(s.bytes_stored, 0);
        metrics.set_bytes_stored(42);
        assert_eq!(metrics.snapshot().bytes_stored, 42);
    }

    #[test]
    fn uptime_is_monotonic_and_present_in_snapshot() {
        let metrics = Metrics::new();
        let first = metrics.uptime_ms();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let second = metrics.uptime_ms();
        assert!(second >= first + 4, "uptime went {first} -> {second}");
        assert!(metrics.snapshot().uptime_ms >= second);
    }

    #[test]
    fn latency_samples_land_in_expected_buckets() {
        let metrics = Metrics::new();
        for ms in [0, 1, 2, 5, 6, 10, 11, 25, 26, 100, 101, 5000, 5001, 60_000] {
            metrics.record_request_latency_ms(ms);
        }
        let s = metrics.snapshot();
        let counts: Vec<u64> = s.latency_buckets.iter().map(|&(_, c)| c).collect();
        // Bounds: 1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, over.
        assert_eq!(counts, vec![2, 2, 2, 2, 1, 1, 1, 0, 0, 0, 1, 2]);
        assert_eq!(metrics.latency_sample_count(), 14);
        let bounds: Vec<u64> = s.latency_buckets.iter().map(|&(b, _)| b).collect();
        assert_eq!(
            bounds,
            vec![1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, u64::MAX]
        );
    }

    #[test]
    fn latency_percentiles_follow_the_histogram() {
        let metrics = Metrics::new();
        assert_eq!(metrics.latency_percentile_ms(50.0), 0);
        // 90 samples at 4 ms (bucket 5) and 10 samples at 900 ms
        // (bucket 1000).
        for _ in 0..90 {
            metrics.record_request_latency_ms(4);
        }
        for _ in 0..10 {
            metrics.record_request_latency_ms(900);
        }
        assert_eq!(metrics.latency_percentile_ms(0.0), 5);
        assert_eq!(metrics.latency_percentile_ms(50.0), 5);
        assert_eq!(metrics.latency_percentile_ms(90.0), 5);
        assert_eq!(metrics.latency_percentile_ms(95.0), 1000);
        assert_eq!(metrics.latency_percentile_ms(99.0), 1000);
        assert_eq!(metrics.latency_percentile_ms(100.0), 1000);
        // Out-of-range percentiles are clamped, and the snapshot agrees
        // with the live histogram.
        assert_eq!(metrics.latency_percentile_ms(250.0), 1000);
        assert_eq!(metrics.latency_percentile_ms(-10.0), 5);
        let s = metrics.snapshot();
        assert_eq!(s.latency_percentile_ms(95.0), 1000);
    }

    #[test]
    fn latency_percentile_of_overflow_samples_reports_largest_bound() {
        let metrics = Metrics::new();
        metrics.record_request_latency_ms(120_000);
        assert_eq!(metrics.latency_percentile_ms(50.0), 5000);
        assert_eq!(metrics.latency_percentile_ms(f64::NAN), 0);
    }

    #[test]
    fn snapshot_rates_use_uptime() {
        let mut s = Metrics::new().snapshot();
        s.uptime_ms = 2_000;
        s.messages_produced = 500;
        s.bytes_produced = 1_000_000;
        assert_eq!(s.messages_per_second(), 250.0);
        assert_eq!(s.bytes_per_second(), 500_000.0);
        s.uptime_ms = 0;
        assert_eq!(s.messages_per_second(), 0.0);
        assert_eq!(s.bytes_per_second(), 0.0);
        assert_eq!(s.request_failure_ratio(), 0.0);
    }

    #[test]
    fn render_text_has_stable_keys_and_values() {
        let metrics = Metrics::new();
        metrics.connection_opened();
        metrics.request_failed();
        metrics.record_produced(128);
        metrics.record_request_latency_ms(3);
        metrics.record_request_latency_ms(9_999);
        let text = metrics.snapshot().render_text();
        for expected in [
            "connections_opened=1",
            "connections_active=1",
            "requests_total=1",
            "requests_failed=1",
            "messages_produced=1",
            "bytes_produced=128",
            "messages_fetched=0",
            "bytes_fetched=0",
            "commits_total=0",
            "dead_lettered_total=0",
            "redeliveries_total=0",
            "segments_rolled=0",
            "retention_deleted_segments=0",
            "bytes_stored=0",
            "uptime_ms=",
            "messages_per_second=",
            "bytes_per_second=",
            "latency_le_1ms=0",
            "latency_le_5ms=1",
            "latency_le_5000ms=0",
            "latency_over_5000ms=1",
        ] {
            assert!(text.contains(expected), "render_text missing {expected:?}:\n{text}");
        }
        // Keys appear in the documented stable order.
        let opened = text.find("connections_opened=").unwrap();
        let produced = text.find("messages_produced=").unwrap();
        let latency = text.find("latency_le_1ms=").unwrap();
        assert!(opened < produced && produced < latency);
        assert!(text.ends_with('\n'));
    }

    #[test]
    fn render_table_is_aligned_and_human_friendly() {
        let mut s = Metrics::new().snapshot();
        s.uptime_ms = 3_723_000;
        s.connections_opened = 12_345;
        s.connections_active = 7;
        s.bytes_produced = 1_572_864;
        s.bytes_stored = 3_355_443;
        let table = s.render_table();
        assert!(table.contains("1h 2m 3s"), "table:\n{table}");
        assert!(table.contains("12,345"));
        assert!(table.contains("1.5 MiB"));
        assert!(table.contains("3.2 MiB"));
        assert!(table.contains("request latency p95"));
        // Every line separates label and value at the same column: the
        // longest label ("segments deleted by retention") sets the width.
        let width = "segments deleted by retention".len();
        for line in table.lines() {
            assert_eq!(&line[width..width + 2], "  ", "misaligned line: {line:?}");
        }
    }

    #[test]
    fn rate_meter_counts_within_the_window() {
        let mut meter = RateMeter::new(10);
        assert_eq!(meter.window_seconds(), 10);
        assert_eq!(meter.rate_per_second(0), 0.0);
        meter.record(10, 0);
        meter.record(20, 1_000);
        meter.record(30, 2_500);
        assert_eq!(meter.total(), 60);
        assert_eq!(meter.window_total(2_500), 60);
        assert_eq!(meter.rate_per_second(2_500), 6.0);
        // Same-second records accumulate into one bucket.
        meter.record(5, 2_900);
        assert_eq!(meter.window_total(2_900), 65);
        assert_eq!(meter.total(), 65);
    }

    #[test]
    fn rate_meter_expires_old_buckets() {
        let mut meter = RateMeter::new(10);
        meter.record(10, 0); // second 0
        meter.record(20, 5_000); // second 5
        // At second 9 the window covers seconds 0..=9: both count.
        assert_eq!(meter.window_total(9_999), 30);
        // At second 10 the window covers seconds 1..=10: second 0 aged out.
        assert_eq!(meter.window_total(10_000), 20);
        assert_eq!(meter.rate_per_second(10_000), 2.0);
        // At second 15 the window covers seconds 6..=15: empty again,
        // while the cumulative total still remembers everything.
        assert_eq!(meter.window_total(15_000), 0);
        assert_eq!(meter.rate_per_second(15_000), 0.0);
        assert_eq!(meter.total(), 30);
    }

    #[test]
    fn rate_meter_wraps_around_the_ring() {
        let mut meter = RateMeter::new(5);
        meter.record(5, 0);
        meter.record(7, 5_000); // reuses the slot of second 0
        assert_eq!(meter.window_total(5_000), 7);
        // A late event for second 0 must not clobber second 5, but it
        // still counts toward the cumulative total.
        meter.record(100, 0);
        assert_eq!(meter.window_total(5_000), 7);
        assert_eq!(meter.total(), 112);
        // Out-of-order events still inside the window are accepted.
        meter.record(3, 4_000);
        assert_eq!(meter.window_total(5_000), 10);
    }

    #[test]
    fn rate_meter_handles_zero_window_and_reset() {
        let mut meter = RateMeter::new(0);
        assert_eq!(meter.window_seconds(), 1);
        meter.record(4, 10_000);
        assert_eq!(meter.rate_per_second(10_500), 4.0);
        assert_eq!(meter.rate_per_second(11_000), 0.0);
        meter.reset();
        assert_eq!(meter.total(), 0);
        assert_eq!(meter.window_total(10_500), 0);
    }

    #[test]
    fn rate_meter_steady_stream_gives_steady_rate() {
        let mut meter = RateMeter::new(60);
        // 100 events every second for two minutes of injected time.
        for second in 0..120i64 {
            meter.record(100, second * 1000);
        }
        assert_eq!(meter.total(), 12_000);
        assert_eq!(meter.window_total(119_000), 6_000);
        assert_eq!(meter.rate_per_second(119_000), 100.0);
    }

    #[test]
    fn format_bytes_table() {
        let cases: &[(u64, &str)] = &[
            (0, "0 B"),
            (512, "512 B"),
            (1023, "1023 B"),
            (1024, "1.0 KiB"),
            (1536, "1.5 KiB"),
            (1_572_864, "1.5 MiB"),
            (3_355_443, "3.2 MiB"),
            (1_073_741_824, "1.0 GiB"),
            (1_099_511_627_776, "1.0 TiB"),
        ];
        for (bytes, expected) in cases {
            assert_eq!(format_bytes(*bytes), *expected, "input {bytes}");
        }
    }

    #[test]
    fn format_count_table() {
        let cases: &[(u64, &str)] = &[
            (0, "0"),
            (7, "7"),
            (999, "999"),
            (1_000, "1,000"),
            (12_345, "12,345"),
            (1_234_567, "1,234,567"),
            (1_000_000_000, "1,000,000,000"),
        ];
        for (count, expected) in cases {
            assert_eq!(format_count(*count), *expected, "input {count}");
        }
        assert_eq!(format_signed_count(-12_345), "-12,345");
        assert_eq!(format_signed_count(0), "0");
    }

    #[test]
    fn format_duration_table() {
        let cases: &[(u64, &str)] = &[
            (0, "0s"),
            (1, "1ms"),
            (250, "250ms"),
            (999, "999ms"),
            (1_000, "1s"),
            (45_000, "45s"),
            (60_000, "1m 0s"),
            (123_000, "2m 3s"),
            (3_600_000, "1h 0m 0s"),
            (7_384_000, "2h 3m 4s"),
            (86_400_000, "1d 0h 0m 0s"),
            (93_784_000, "1d 2h 3m 4s"),
            (1_500, "1s"),
        ];
        for (ms, expected) in cases {
            assert_eq!(format_duration_ms(*ms), *expected, "input {ms}");
        }
    }

    #[test]
    fn concurrent_increments_sum_correctly() {
        let metrics = Arc::new(Metrics::new());
        let threads = 8;
        let per_thread = 10_000u64;
        let mut handles = Vec::new();
        for _ in 0..threads {
            let shared = Arc::clone(&metrics);
            handles.push(std::thread::spawn(move || {
                for _ in 0..per_thread {
                    shared.connection_opened();
                    shared.request_ok();
                    shared.record_produced(16);
                    shared.record_fetched(1, 16);
                    shared.record_commit();
                    shared.record_request_latency_ms(7);
                    shared.add_bytes_stored(16);
                }
                for _ in 0..per_thread {
                    shared.connection_closed();
                }
            }));
        }
        for handle in handles {
            handle.join().expect("worker thread panicked");
        }
        let total = threads as u64 * per_thread;
        let s = metrics.snapshot();
        assert_eq!(s.connections_opened, total);
        assert_eq!(s.connections_active, 0);
        assert_eq!(s.requests_total, total);
        assert_eq!(s.messages_produced, total);
        assert_eq!(s.bytes_produced, total * 16);
        assert_eq!(s.messages_fetched, total);
        assert_eq!(s.bytes_fetched, total * 16);
        assert_eq!(s.commits_total, total);
        assert_eq!(s.bytes_stored, total * 16);
        assert_eq!(metrics.latency_sample_count(), total);
        assert_eq!(metrics.latency_percentile_ms(50.0), 10);
    }
}
