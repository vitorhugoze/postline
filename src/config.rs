//! Broker configuration: defaults, a small line-oriented file format,
//! human-friendly value parsers, and validation.
//!
//! The configuration file format is deliberately plain:
//!
//! ```text
//! # Lines starting with '#' are comments. Blank lines are ignored.
//! [broker]
//! bind_addr = 127.0.0.1:7373
//! data_dir = postline-data
//! default_partitions = 4
//! segment_max_bytes = 64MiB
//! retention_ms = 7d
//! log_level = info
//! ```
//!
//! Rules of the format:
//!
//! * Each setting is one `key = value` line. Whitespace around the key,
//!   the `=` sign, and the value is ignored.
//! * Section headers such as `[broker]` are accepted and ignored; they
//!   exist only so operators can group related settings visually.
//! * Keys may be dotted. Only the part after the last dot is used, so
//!   `broker.bind_addr`, `postline.broker.bind_addr`, and `bind_addr`
//!   all set the same field. Hyphens in keys are treated as underscores,
//!   and keys are matched case-insensitively.
//! * A trailing comment introduced by ` #` is stripped from a value,
//!   unless the value is wrapped in double quotes.
//! * String values may optionally be wrapped in double quotes.
//! * Byte-sized fields accept plain byte counts as well as suffixed
//!   sizes such as `512KiB`, `64MiB`, `1MB`, or `2GiB` (see
//!   [`parse_byte_size`]).
//! * Duration fields (the `*_ms` settings) accept plain millisecond
//!   counts as well as suffixed durations such as `500ms`, `30s`, `5m`,
//!   `2h`, or `7d` (see [`parse_duration_ms`]).
//! * Unknown keys are an error, so a typo in a configuration file is
//!   reported instead of being silently ignored.
//!
//! This module has no dependencies beyond the standard library and does
//! not depend on any sibling module.

use std::fmt;
use std::path::{Path, PathBuf};

/// One mebibyte, used for the default size limits below.
const MIB: u64 = 1024 * 1024;

/// Severity threshold for broker log output.
///
/// The variants are ordered from least to most verbose:
/// `Error < Warn < Info < Debug < Trace`. A configured level admits
/// messages at its own severity and at every more severe level, which
/// is what [`LogLevel::allows`] expresses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogLevel {
    /// Only failures that need operator attention.
    Error,
    /// Recoverable problems and unusual conditions.
    Warn,
    /// Normal lifecycle and progress messages. This is the default.
    Info,
    /// Detailed diagnostics for troubleshooting.
    Debug,
    /// Very fine-grained tracing of individual operations.
    Trace,
}

impl LogLevel {
    /// Parses a level name, case-insensitively.
    ///
    /// Accepts `error`, `warn`, `warning`, `info`, `debug`, and
    /// `trace`. Returns `None` for anything else.
    pub fn parse(text: &str) -> Option<Self> {
        match text.trim().to_ascii_lowercase().as_str() {
            "error" => Some(LogLevel::Error),
            "warn" | "warning" => Some(LogLevel::Warn),
            "info" => Some(LogLevel::Info),
            "debug" => Some(LogLevel::Debug),
            "trace" => Some(LogLevel::Trace),
            _ => None,
        }
    }

    /// Returns the canonical lowercase name of this level.
    pub fn as_str(&self) -> &'static str {
        match self {
            LogLevel::Error => "error",
            LogLevel::Warn => "warn",
            LogLevel::Info => "info",
            LogLevel::Debug => "debug",
            LogLevel::Trace => "trace",
        }
    }

    /// Returns `true` when a message at level `other` should be emitted
    /// while this level is configured.
    ///
    /// For example, `LogLevel::Info.allows(LogLevel::Warn)` is `true`
    /// because warnings are more severe than informational messages,
    /// while `LogLevel::Info.allows(LogLevel::Debug)` is `false`.
    pub fn allows(&self, other: LogLevel) -> bool {
        *self >= other
    }

    /// Returns every level, from least to most verbose.
    pub fn all() -> [LogLevel; 5] {
        [
            LogLevel::Error,
            LogLevel::Warn,
            LogLevel::Info,
            LogLevel::Debug,
            LogLevel::Trace,
        ]
    }
}

impl fmt::Display for LogLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Everything that can go wrong while reading or checking configuration.
///
/// The `Io` variant stores the operating-system error rendered as a
/// string rather than holding a `std::io::Error`. That keeps the whole
/// enum `Clone` and `PartialEq`, which makes configuration handling
/// easy to test and to pass between threads; the rendered message still
/// contains the original error description.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigError {
    /// A key that does not name any known setting.
    UnknownKey(String),
    /// A known key whose value could not be parsed.
    InvalidValue {
        /// The normalized key that was being set.
        key: String,
        /// The raw value text that failed to parse.
        value: String,
        /// A short explanation of why the value is not acceptable.
        reason: String,
    },
    /// The configuration file could not be read.
    Io(String),
    /// Individually parseable values that are inconsistent or out of
    /// range when considered together.
    Validation(String),
}

impl ConfigError {
    fn invalid(key: &str, value: &str, reason: impl Into<String>) -> Self {
        ConfigError::InvalidValue {
            key: key.to_string(),
            value: value.to_string(),
            reason: reason.into(),
        }
    }

    fn validation(reason: impl Into<String>) -> Self {
        ConfigError::Validation(reason.into())
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::UnknownKey(key) => write!(f, "unknown configuration key: {key}"),
            ConfigError::InvalidValue { key, value, reason } => {
                write!(f, "invalid value for {key}: {value:?} ({reason})")
            }
            ConfigError::Io(message) => write!(f, "could not read configuration: {message}"),
            ConfigError::Validation(message) => write!(f, "invalid configuration: {message}"),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Complete broker configuration.
///
/// Every field is public so callers can build a configuration in code,
/// start from [`BrokerConfig::default`], and override only what they
/// need. Call [`BrokerConfig::validate`] before use when values come
/// from an untrusted source; the parsing entry points already validate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerConfig {
    /// Address the broker listens on, as `host:port`.
    pub bind_addr: String,
    /// Directory holding topic data and broker state.
    pub data_dir: PathBuf,
    /// Partition count used when a topic is created without one.
    pub default_partitions: u32,
    /// Largest partition count a single topic may have.
    pub max_partitions: u32,
    /// Size at which an append-only segment file is rolled over.
    pub segment_max_bytes: u64,
    /// Largest accepted message payload, in bytes.
    pub max_message_bytes: usize,
    /// Largest number of client connections served at once.
    pub max_connections: usize,
    /// How long records are kept, in milliseconds. `-1` keeps records
    /// forever; `0` makes records eligible for removal immediately.
    pub retention_ms: i64,
    /// Per-partition byte budget for retained data. `0` is unlimited.
    pub retention_bytes: u64,
    /// Interval between retention sweeps, in milliseconds.
    pub retention_check_ms: u64,
    /// Flush data to disk after this many appended records. `1` flushes
    /// after every record; `0` flushes only on shutdown and segment
    /// roll.
    pub fsync_every_records: u64,
    /// Deadline applied to a single client request, in milliseconds.
    pub request_timeout_ms: u64,
    /// Suffix appended to a topic name to form its dead-letter topic.
    pub dead_letter_suffix: String,
    /// Delivery attempts allowed before a record is dead-lettered.
    pub max_delivery_attempts: u32,
    /// Delay before the first redelivery, in milliseconds. Later
    /// attempts back off exponentially from this base.
    pub redelivery_base_delay_ms: u64,
    /// Upper bound for the redelivery backoff, in milliseconds.
    pub redelivery_max_delay_ms: u64,
    /// How long a consumer group member may stay silent before it is
    /// considered gone, in milliseconds.
    pub group_session_timeout_ms: u64,
    /// Largest number of records returned by one fetch request.
    pub fetch_max_records: usize,
    /// Largest number of payload bytes returned by one fetch request.
    pub fetch_max_bytes: usize,
    /// Minimum severity of log messages that are emitted.
    pub log_level: LogLevel,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        BrokerConfig {
            bind_addr: "127.0.0.1:7373".to_string(),
            data_dir: PathBuf::from("postline-data"),
            default_partitions: 4,
            max_partitions: 256,
            segment_max_bytes: 64 * MIB,
            max_message_bytes: MIB as usize,
            max_connections: 256,
            retention_ms: 7 * 24 * 60 * 60 * 1000,
            retention_bytes: 0,
            retention_check_ms: 60_000,
            fsync_every_records: 1,
            request_timeout_ms: 30_000,
            dead_letter_suffix: ".dead".to_string(),
            max_delivery_attempts: 5,
            redelivery_base_delay_ms: 1_000,
            redelivery_max_delay_ms: 60_000,
            group_session_timeout_ms: 30_000,
            fetch_max_records: 500,
            fetch_max_bytes: 4 * MIB as usize,
            log_level: LogLevel::Info,
        }
    }
}

/// Every key accepted by [`BrokerConfig::set`], in declaration order.
pub const KNOWN_KEYS: &[&str] = &[
    "bind_addr",
    "data_dir",
    "default_partitions",
    "max_partitions",
    "segment_max_bytes",
    "max_message_bytes",
    "max_connections",
    "retention_ms",
    "retention_bytes",
    "retention_check_ms",
    "fsync_every_records",
    "request_timeout_ms",
    "dead_letter_suffix",
    "max_delivery_attempts",
    "redelivery_base_delay_ms",
    "redelivery_max_delay_ms",
    "group_session_timeout_ms",
    "fetch_max_records",
    "fetch_max_bytes",
    "log_level",
];

/// Normalizes a raw key: trims whitespace, lowercases it, turns hyphens
/// into underscores, and keeps only the part after the last dot so that
/// dotted keys such as `broker.bind_addr` resolve to `bind_addr`.
fn normalize_key(raw: &str) -> String {
    let lowered = raw.trim().to_ascii_lowercase().replace('-', "_");
    match lowered.rfind('.') {
        Some(index) => lowered[index + 1..].to_string(),
        None => lowered,
    }
}

/// Removes one pair of surrounding double quotes, if present.
fn unquote(text: &str) -> &str {
    let trimmed = text.trim();
    if trimmed.len() >= 2 && trimmed.starts_with('"') && trimmed.ends_with('"') {
        &trimmed[1..trimmed.len() - 1]
    } else {
        trimmed
    }
}

/// Strips a trailing ` #...` comment from a value. Quoted values keep
/// their contents untouched so paths containing `#` survive when quoted.
fn strip_inline_comment(value: &str) -> &str {
    let trimmed = value.trim();
    if trimmed.starts_with('"') {
        return trimmed;
    }
    match trimmed.find(" #") {
        Some(index) => trimmed[..index].trim_end(),
        None => trimmed,
    }
}

/// Parses a human-friendly byte size into a byte count.
///
/// A plain number is a byte count. Suffixes are case-insensitive and
/// may be separated from the number by a space. Binary suffixes use
/// powers of 1024 (`B`, `KiB`, `MiB`, `GiB`, `TiB`, and the short forms
/// `K`, `M`, `G`, `T`); decimal suffixes use powers of 1000 (`KB`,
/// `MB`, `GB`, `TB`). Fractional values such as `1.5MiB` are accepted
/// and rounded to the nearest byte. Negative sizes and results that
/// overflow `u64` are errors.
pub fn parse_byte_size(text: &str) -> Result<u64, ConfigError> {
    parse_byte_size_for_key("value", text)
}

fn parse_byte_size_for_key(key: &str, text: &str) -> Result<u64, ConfigError> {
    let cleaned = unquote(text).trim();
    if cleaned.is_empty() {
        return Err(ConfigError::invalid(key, text, "empty byte size"));
    }
    // Split the leading numeric part (digits, one dot, optional sign)
    // from the trailing unit suffix.
    let split = cleaned
        .find(|c: char| !(c.is_ascii_digit() || c == '.' || c == '+' || c == '-'))
        .unwrap_or(cleaned.len());
    let (number_part, unit_part) = cleaned.split_at(split);
    let unit = unit_part.trim().to_ascii_lowercase();
    let multiplier: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" | "kib" => 1024,
        "m" | "mib" => 1024 * 1024,
        "g" | "gib" => 1024 * 1024 * 1024,
        "t" | "tib" => 1024 * 1024 * 1024 * 1024,
        "kb" => 1_000,
        "mb" => 1_000_000,
        "gb" => 1_000_000_000,
        "tb" => 1_000_000_000_000,
        _ => {
            return Err(ConfigError::invalid(
                key,
                text,
                format!("unknown size unit {unit:?}; use B, KiB, MiB, GiB, KB, MB, or GB"),
            ));
        }
    };
    if number_part.is_empty() || number_part == "+" || number_part == "-" || number_part == "." {
        return Err(ConfigError::invalid(key, text, "missing number before size unit"));
    }
    // Integer inputs take an exact checked path; only fractional inputs
    // go through floating point.
    if !number_part.contains('.') {
        let value: i128 = number_part
            .parse()
            .map_err(|_| ConfigError::invalid(key, text, "not a valid byte size"))?;
        if value < 0 {
            return Err(ConfigError::invalid(key, text, "byte size must not be negative"));
        }
        let total = value
            .checked_mul(multiplier as i128)
            .ok_or_else(|| ConfigError::invalid(key, text, "byte size is too large"))?;
        return u64::try_from(total)
            .map_err(|_| ConfigError::invalid(key, text, "byte size is too large"));
    }
    let value: f64 = number_part
        .parse()
        .map_err(|_| ConfigError::invalid(key, text, "not a valid byte size"))?;
    if !value.is_finite() || value < 0.0 {
        return Err(ConfigError::invalid(key, text, "byte size must not be negative"));
    }
    let total = value * multiplier as f64;
    if total > u64::MAX as f64 {
        return Err(ConfigError::invalid(key, text, "byte size is too large"));
    }
    Ok(total.round() as u64)
}

/// Parses a human-friendly duration into milliseconds.
///
/// A plain number is a millisecond count. Suffixes are case-insensitive
/// and may be separated from the number by a space: `ms` for
/// milliseconds, `s` for seconds, `m` for minutes, `h` for hours, and
/// `d` for days. Fractional values such as `1.5s` are accepted and
/// rounded to the nearest millisecond. A leading minus sign is allowed
/// so that sentinel values such as `-1` (keep forever) parse cleanly.
pub fn parse_duration_ms(text: &str) -> Result<i64, ConfigError> {
    parse_duration_ms_for_key("value", text)
}

fn parse_duration_ms_for_key(key: &str, text: &str) -> Result<i64, ConfigError> {
    let cleaned = unquote(text).trim();
    if cleaned.is_empty() {
        return Err(ConfigError::invalid(key, text, "empty duration"));
    }
    let split = cleaned
        .find(|c: char| !(c.is_ascii_digit() || c == '.' || c == '+' || c == '-'))
        .unwrap_or(cleaned.len());
    let (number_part, unit_part) = cleaned.split_at(split);
    let unit = unit_part.trim().to_ascii_lowercase();
    let multiplier: i64 = match unit.as_str() {
        "" | "ms" => 1,
        "s" | "sec" | "secs" | "second" | "seconds" => 1_000,
        "m" | "min" | "mins" | "minute" | "minutes" => 60_000,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3_600_000,
        "d" | "day" | "days" => 86_400_000,
        _ => {
            return Err(ConfigError::invalid(
                key,
                text,
                format!("unknown duration unit {unit:?}; use ms, s, m, h, or d"),
            ));
        }
    };
    if number_part.is_empty() || number_part == "+" || number_part == "-" || number_part == "." {
        return Err(ConfigError::invalid(key, text, "missing number before duration unit"));
    }
    if !number_part.contains('.') {
        let value: i64 = number_part
            .parse()
            .map_err(|_| ConfigError::invalid(key, text, "not a valid duration"))?;
        return value
            .checked_mul(multiplier)
            .ok_or_else(|| ConfigError::invalid(key, text, "duration is too large"));
    }
    let value: f64 = number_part
        .parse()
        .map_err(|_| ConfigError::invalid(key, text, "not a valid duration"))?;
    if !value.is_finite() {
        return Err(ConfigError::invalid(key, text, "not a valid duration"));
    }
    let total = value * multiplier as f64;
    if total > i64::MAX as f64 || total < i64::MIN as f64 {
        return Err(ConfigError::invalid(key, text, "duration is too large"));
    }
    Ok(total.round() as i64)
}

fn parse_u64_field(key: &str, value: &str) -> Result<u64, ConfigError> {
    unquote(value)
        .trim()
        .parse::<u64>()
        .map_err(|_| ConfigError::invalid(key, value, "expected a non-negative whole number"))
}

fn parse_u32_field(key: &str, value: &str) -> Result<u32, ConfigError> {
    let parsed = parse_u64_field(key, value)?;
    u32::try_from(parsed)
        .map_err(|_| ConfigError::invalid(key, value, "number is too large for this setting"))
}

fn parse_usize_field(key: &str, value: &str) -> Result<usize, ConfigError> {
    let parsed = parse_u64_field(key, value)?;
    usize::try_from(parsed)
        .map_err(|_| ConfigError::invalid(key, value, "number is too large for this setting"))
}

fn parse_byte_field(key: &str, value: &str) -> Result<u64, ConfigError> {
    parse_byte_size_for_key(key, value)
}

fn parse_byte_usize_field(key: &str, value: &str) -> Result<usize, ConfigError> {
    let parsed = parse_byte_size_for_key(key, value)?;
    usize::try_from(parsed)
        .map_err(|_| ConfigError::invalid(key, value, "size is too large for this setting"))
}

fn parse_duration_u64_field(key: &str, value: &str) -> Result<u64, ConfigError> {
    let parsed = parse_duration_ms_for_key(key, value)?;
    u64::try_from(parsed)
        .map_err(|_| ConfigError::invalid(key, value, "duration must not be negative"))
}

/// Checks the shape of a `host:port` address without doing any name
/// resolution: the host part must be non-empty and made of hostname or
/// address characters (bracketed IPv6 literals are accepted), and the
/// port part must be a decimal number in `0..=65535`.
fn validate_bind_addr(addr: &str) -> Result<(), ConfigError> {
    let fail = |reason: &str| {
        Err(ConfigError::validation(format!(
            "bind_addr {addr:?} is not a valid host:port address: {reason}"
        )))
    };
    if addr.trim() != addr || addr.is_empty() {
        return fail("address must not be empty or padded with whitespace");
    }
    let (host, port_text) = if let Some(rest) = addr.strip_prefix('[') {
        // Bracketed literal, for example [::1]:7373.
        match rest.split_once("]:") {
            Some((host, port)) => (host, port),
            None => return fail("bracketed address must look like [host]:port"),
        }
    } else {
        match addr.rsplit_once(':') {
            Some((host, port)) => (host, port),
            None => return fail("missing ':' between host and port"),
        }
    };
    if host.is_empty() {
        return fail("host part is empty");
    }
    let host_ok = host
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ':' | '%'));
    if !host_ok {
        return fail("host part contains characters that are not allowed");
    }
    if port_text.is_empty() || !port_text.chars().all(|c| c.is_ascii_digit()) {
        return fail("port part must be a decimal number");
    }
    let port: u32 = port_text
        .parse()
        .map_err(|_| ConfigError::validation(format!("bind_addr {addr:?} has an unreadable port")))?;
    if port > 65_535 {
        return fail("port must be between 0 and 65535");
    }
    Ok(())
}

/// Returns `true` for characters allowed in a topic name and therefore
/// in the dead-letter suffix: letters, digits, dots, hyphens, and
/// underscores.
fn is_topic_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_')
}

/// Formats a byte count compactly for summaries, for example
/// `512 B`, `1.5 KiB`, or `64.0 MiB`.
fn describe_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// Quotes a string value for [`BrokerConfig::to_config_string`] when it
/// contains characters that would otherwise change how the line parses.
fn quote_if_needed(value: &str) -> String {
    let needs_quotes = value.is_empty()
        || value.trim() != value
        || value.contains('#')
        || value.contains('"')
        || value.chars().any(|c| c.is_whitespace());
    if needs_quotes {
        format!("\"{value}\"")
    } else {
        value.to_string()
    }
}

impl BrokerConfig {
    /// Parses configuration text on top of the defaults, then validates
    /// the result. Later lines override earlier ones.
    pub fn parse_str(text: &str) -> Result<Self, ConfigError> {
        let mut config = BrokerConfig::default();
        for line in text.lines() {
            config.apply_line(line)?;
        }
        config.validate()?;
        Ok(config)
    }

    /// Reads and parses a configuration file from disk.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|err| {
            ConfigError::Io(format!("{}: {err}", path.display()))
        })?;
        BrokerConfig::parse_str(&text)
    }

    /// Applies one line of configuration text.
    ///
    /// Blank lines, comment lines, and section headers are accepted and
    /// change nothing. Any other line must contain `key = value`.
    /// This does not run full validation; call [`BrokerConfig::validate`]
    /// once all lines have been applied.
    pub fn apply_line(&mut self, line: &str) -> Result<(), ConfigError> {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            return Ok(());
        }
        if trimmed.starts_with('[') {
            // Section headers group settings visually and carry no
            // meaning of their own, but a malformed one is still a
            // mistake worth reporting.
            if trimmed.ends_with(']') && trimmed.len() >= 3 {
                return Ok(());
            }
            return Err(ConfigError::invalid(
                "section",
                trimmed,
                "section header must look like [name]",
            ));
        }
        let (key, value) = trimmed.split_once('=').ok_or_else(|| {
            ConfigError::invalid(trimmed, "", "expected a line of the form key = value")
        })?;
        self.set(key, strip_inline_comment(value))
    }

    /// Sets one field from its key and raw value text.
    ///
    /// The key is normalized as described in the module documentation,
    /// so dotted and hyphenated spellings work. Unknown keys and
    /// unparsable values are errors. This does not run full validation,
    /// which lets callers set related fields in any order.
    pub fn set(&mut self, key: &str, value: &str) -> Result<(), ConfigError> {
        let normalized = normalize_key(key);
        let value = value.trim();
        match normalized.as_str() {
            "bind_addr" => self.bind_addr = unquote(value).to_string(),
            "data_dir" => self.data_dir = PathBuf::from(unquote(value)),
            "default_partitions" => {
                self.default_partitions = parse_u32_field(&normalized, value)?;
            }
            "max_partitions" => self.max_partitions = parse_u32_field(&normalized, value)?,
            "segment_max_bytes" => {
                self.segment_max_bytes = parse_byte_field(&normalized, value)?;
            }
            "max_message_bytes" => {
                self.max_message_bytes = parse_byte_usize_field(&normalized, value)?;
            }
            "max_connections" => {
                self.max_connections = parse_usize_field(&normalized, value)?;
            }
            "retention_ms" => {
                self.retention_ms = parse_duration_ms_for_key(&normalized, value)?;
            }
            "retention_bytes" => {
                self.retention_bytes = parse_byte_field(&normalized, value)?;
            }
            "retention_check_ms" => {
                self.retention_check_ms = parse_duration_u64_field(&normalized, value)?;
            }
            "fsync_every_records" => {
                self.fsync_every_records = parse_u64_field(&normalized, value)?;
            }
            "request_timeout_ms" => {
                self.request_timeout_ms = parse_duration_u64_field(&normalized, value)?;
            }
            "dead_letter_suffix" => {
                self.dead_letter_suffix = unquote(value).to_string();
            }
            "max_delivery_attempts" => {
                self.max_delivery_attempts = parse_u32_field(&normalized, value)?;
            }
            "redelivery_base_delay_ms" => {
                self.redelivery_base_delay_ms = parse_duration_u64_field(&normalized, value)?;
            }
            "redelivery_max_delay_ms" => {
                self.redelivery_max_delay_ms = parse_duration_u64_field(&normalized, value)?;
            }
            "group_session_timeout_ms" => {
                self.group_session_timeout_ms = parse_duration_u64_field(&normalized, value)?;
            }
            "fetch_max_records" => {
                self.fetch_max_records = parse_usize_field(&normalized, value)?;
            }
            "fetch_max_bytes" => {
                self.fetch_max_bytes = parse_byte_usize_field(&normalized, value)?;
            }
            "log_level" => {
                self.log_level = LogLevel::parse(unquote(value)).ok_or_else(|| {
                    ConfigError::invalid(
                        &normalized,
                        value,
                        "expected one of error, warn, info, debug, trace",
                    )
                })?;
            }
            _ => return Err(ConfigError::UnknownKey(normalized)),
        }
        Ok(())
    }

    /// Returns `true` when `key` (after normalization) names a known
    /// setting.
    pub fn is_known_key(key: &str) -> bool {
        KNOWN_KEYS.contains(&normalize_key(key).as_str())
    }

    /// Checks every field and the relationships between fields.
    ///
    /// The rules are: the bind address has `host:port` shape with a
    /// numeric port; the data directory is non-empty; partition counts
    /// satisfy `1 <= default_partitions <= max_partitions`; segments are
    /// at least 4 KiB; messages are between 64 bytes and 16 MiB; at
    /// least one connection is allowed; `retention_ms` is `-1` or
    /// non-negative; the dead-letter suffix is non-empty, starts with
    /// `.`, `-`, or `_`, and uses topic-name characters; at least one
    /// delivery attempt is allowed; the redelivery base delay does not
    /// exceed the maximum delay; and both fetch limits are at least 1.
    pub fn validate(&self) -> Result<(), ConfigError> {
        validate_bind_addr(&self.bind_addr)?;
        if self.data_dir.as_os_str().is_empty() {
            return Err(ConfigError::validation("data_dir must not be empty"));
        }
        if self.max_partitions == 0 {
            return Err(ConfigError::validation("max_partitions must be at least 1"));
        }
        if self.default_partitions == 0 {
            return Err(ConfigError::validation(
                "default_partitions must be at least 1",
            ));
        }
        if self.default_partitions > self.max_partitions {
            return Err(ConfigError::validation(format!(
                "default_partitions ({}) must not exceed max_partitions ({})",
                self.default_partitions, self.max_partitions
            )));
        }
        if self.segment_max_bytes < 4096 {
            return Err(ConfigError::validation(format!(
                "segment_max_bytes ({}) must be at least 4096",
                self.segment_max_bytes
            )));
        }
        if self.max_message_bytes < 64 {
            return Err(ConfigError::validation(format!(
                "max_message_bytes ({}) must be at least 64",
                self.max_message_bytes
            )));
        }
        if self.max_message_bytes > 16 * MIB as usize {
            return Err(ConfigError::validation(format!(
                "max_message_bytes ({}) must not exceed 16 MiB",
                self.max_message_bytes
            )));
        }
        if self.max_connections == 0 {
            return Err(ConfigError::validation("max_connections must be at least 1"));
        }
        if self.retention_ms < -1 {
            return Err(ConfigError::validation(format!(
                "retention_ms ({}) must be -1 (keep forever) or non-negative",
                self.retention_ms
            )));
        }
        let suffix = &self.dead_letter_suffix;
        if suffix.is_empty() {
            return Err(ConfigError::validation("dead_letter_suffix must not be empty"));
        }
        let first = suffix.chars().next().unwrap_or('.');
        if !matches!(first, '.' | '-' | '_') {
            return Err(ConfigError::validation(format!(
                "dead_letter_suffix {suffix:?} must start with '.', '-', or '_'"
            )));
        }
        if !suffix.chars().all(is_topic_name_char) {
            return Err(ConfigError::validation(format!(
                "dead_letter_suffix {suffix:?} may only contain letters, digits, '.', '-', and '_'"
            )));
        }
        if self.max_delivery_attempts == 0 {
            return Err(ConfigError::validation(
                "max_delivery_attempts must be at least 1",
            ));
        }
        if self.redelivery_base_delay_ms > self.redelivery_max_delay_ms {
            return Err(ConfigError::validation(format!(
                "redelivery_base_delay_ms ({}) must not exceed redelivery_max_delay_ms ({})",
                self.redelivery_base_delay_ms, self.redelivery_max_delay_ms
            )));
        }
        if self.fetch_max_records == 0 {
            return Err(ConfigError::validation("fetch_max_records must be at least 1"));
        }
        if self.fetch_max_bytes == 0 {
            return Err(ConfigError::validation("fetch_max_bytes must be at least 1"));
        }
        Ok(())
    }

    /// Renders the configuration in the same line format that
    /// [`BrokerConfig::parse_str`] reads, so the output round-trips:
    /// parsing it yields an equal configuration. Sizes and durations
    /// are written as plain numbers to keep the round trip exact.
    pub fn to_config_string(&self) -> String {
        let pairs: [(&str, String); 20] = [
            ("bind_addr", quote_if_needed(&self.bind_addr)),
            ("data_dir", quote_if_needed(&self.data_dir.to_string_lossy())),
            ("default_partitions", self.default_partitions.to_string()),
            ("max_partitions", self.max_partitions.to_string()),
            ("segment_max_bytes", self.segment_max_bytes.to_string()),
            ("max_message_bytes", self.max_message_bytes.to_string()),
            ("max_connections", self.max_connections.to_string()),
            ("retention_ms", self.retention_ms.to_string()),
            ("retention_bytes", self.retention_bytes.to_string()),
            ("retention_check_ms", self.retention_check_ms.to_string()),
            ("fsync_every_records", self.fsync_every_records.to_string()),
            ("request_timeout_ms", self.request_timeout_ms.to_string()),
            ("dead_letter_suffix", quote_if_needed(&self.dead_letter_suffix)),
            ("max_delivery_attempts", self.max_delivery_attempts.to_string()),
            ("redelivery_base_delay_ms", self.redelivery_base_delay_ms.to_string()),
            ("redelivery_max_delay_ms", self.redelivery_max_delay_ms.to_string()),
            ("group_session_timeout_ms", self.group_session_timeout_ms.to_string()),
            ("fetch_max_records", self.fetch_max_records.to_string()),
            ("fetch_max_bytes", self.fetch_max_bytes.to_string()),
            ("log_level", self.log_level.as_str().to_string()),
        ];
        let mut out = String::from("# postline broker configuration\n");
        for (key, value) in pairs {
            out.push_str(&format!("{key} = {value}\n"));
        }
        out
    }

    /// Human-readable one-line-per-setting summary, suitable for a
    /// startup log. Sizes are shown in friendly units and the special
    /// sentinel values are spelled out.
    pub fn summary_lines(&self) -> Vec<String> {
        let retention = if self.retention_ms == -1 {
            "keep forever".to_string()
        } else {
            format!("{} ms", self.retention_ms)
        };
        let retention_bytes = if self.retention_bytes == 0 {
            "unlimited".to_string()
        } else {
            describe_bytes(self.retention_bytes)
        };
        let fsync = if self.fsync_every_records == 0 {
            "only on shutdown and segment roll".to_string()
        } else {
            format!("every {} record(s)", self.fsync_every_records)
        };
        vec![
            format!("bind_addr: {}", self.bind_addr),
            format!("data_dir: {}", self.data_dir.display()),
            format!(
                "partitions: default {}, max {}",
                self.default_partitions, self.max_partitions
            ),
            format!("segment_max_bytes: {}", describe_bytes(self.segment_max_bytes)),
            format!("max_message_bytes: {}", describe_bytes(self.max_message_bytes as u64)),
            format!("max_connections: {}", self.max_connections),
            format!("retention: {retention}, byte budget {retention_bytes}"),
            format!("retention_check_ms: {}", self.retention_check_ms),
            format!("fsync: {fsync}"),
            format!("request_timeout_ms: {}", self.request_timeout_ms),
            format!("dead_letter_suffix: {}", self.dead_letter_suffix),
            format!("max_delivery_attempts: {}", self.max_delivery_attempts),
            format!(
                "redelivery delay: base {} ms, max {} ms",
                self.redelivery_base_delay_ms, self.redelivery_max_delay_ms
            ),
            format!("group_session_timeout_ms: {}", self.group_session_timeout_ms),
            format!(
                "fetch limits: {} record(s), {}",
                self.fetch_max_records,
                describe_bytes(self.fetch_max_bytes as u64)
            ),
            format!("log_level: {}", self.log_level.as_str()),
        ]
    }

    /// Returns `true` when age-based retention is enabled, that is,
    /// when records are not kept forever.
    pub fn retention_enabled(&self) -> bool {
        self.retention_ms >= 0
    }

    /// Returns `true` when a per-partition byte budget is configured.
    pub fn retention_bytes_enabled(&self) -> bool {
        self.retention_bytes > 0
    }

    /// Delay before redelivery attempt `attempt` (1-based: the first
    /// retry is attempt 1). The delay doubles with each attempt,
    /// starting from `redelivery_base_delay_ms`, and is capped at
    /// `redelivery_max_delay_ms`. Saturating arithmetic keeps very
    /// large attempt numbers safe.
    pub fn redelivery_delay_ms(&self, attempt: u32) -> u64 {
        let shift = attempt.saturating_sub(1).min(63);
        // Saturating multiplication, not a bare shift: shifting a large
        // base by 63 places would wrap instead of saturating.
        let scaled = self
            .redelivery_base_delay_ms
            .saturating_mul(1u64 << shift);
        scaled.min(self.redelivery_max_delay_ms)
    }

    /// Name of the dead-letter topic for `topic`.
    pub fn dead_letter_topic(&self, topic: &str) -> String {
        format!("{topic}{}", self.dead_letter_suffix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_specification_and_validate() {
        let config = BrokerConfig::default();
        assert_eq!(config.bind_addr, "127.0.0.1:7373");
        assert_eq!(config.data_dir, PathBuf::from("postline-data"));
        assert_eq!(config.default_partitions, 4);
        assert_eq!(config.max_partitions, 256);
        assert_eq!(config.segment_max_bytes, 64 * 1024 * 1024);
        assert_eq!(config.max_message_bytes, 1024 * 1024);
        assert_eq!(config.max_connections, 256);
        assert_eq!(config.retention_ms, 7 * 24 * 60 * 60 * 1000);
        assert_eq!(config.retention_bytes, 0);
        assert_eq!(config.retention_check_ms, 60_000);
        assert_eq!(config.fsync_every_records, 1);
        assert_eq!(config.request_timeout_ms, 30_000);
        assert_eq!(config.dead_letter_suffix, ".dead");
        assert_eq!(config.max_delivery_attempts, 5);
        assert_eq!(config.redelivery_base_delay_ms, 1_000);
        assert_eq!(config.redelivery_max_delay_ms, 60_000);
        assert_eq!(config.group_session_timeout_ms, 30_000);
        assert_eq!(config.fetch_max_records, 500);
        assert_eq!(config.fetch_max_bytes, 4 * 1024 * 1024);
        assert_eq!(config.log_level, LogLevel::Info);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn parse_full_example_config() {
        let text = "\
# example broker settings
[broker]
bind_addr = 0.0.0.0:9000
data_dir = /var/lib/postline
default_partitions = 8
max_partitions = 512
segment_max_bytes = 128MiB
max_message_bytes = 2MiB
max_connections = 1024
retention_ms = 30d
retention_bytes = 10GiB
retention_check_ms = 5m
fsync_every_records = 100
request_timeout_ms = 10s
dead_letter_suffix = .undelivered
max_delivery_attempts = 3
redelivery_base_delay_ms = 250ms
redelivery_max_delay_ms = 30s
group_session_timeout_ms = 45s
fetch_max_records = 1000
fetch_max_bytes = 8MiB
log_level = debug
";
        let config = BrokerConfig::parse_str(text).expect("example should parse");
        assert_eq!(config.bind_addr, "0.0.0.0:9000");
        assert_eq!(config.data_dir, PathBuf::from("/var/lib/postline"));
        assert_eq!(config.default_partitions, 8);
        assert_eq!(config.max_partitions, 512);
        assert_eq!(config.segment_max_bytes, 128 * 1024 * 1024);
        assert_eq!(config.max_message_bytes, 2 * 1024 * 1024);
        assert_eq!(config.max_connections, 1024);
        assert_eq!(config.retention_ms, 30 * 86_400_000);
        assert_eq!(config.retention_bytes, 10 * 1024 * 1024 * 1024);
        assert_eq!(config.retention_check_ms, 300_000);
        assert_eq!(config.fsync_every_records, 100);
        assert_eq!(config.request_timeout_ms, 10_000);
        assert_eq!(config.dead_letter_suffix, ".undelivered");
        assert_eq!(config.max_delivery_attempts, 3);
        assert_eq!(config.redelivery_base_delay_ms, 250);
        assert_eq!(config.redelivery_max_delay_ms, 30_000);
        assert_eq!(config.group_session_timeout_ms, 45_000);
        assert_eq!(config.fetch_max_records, 1000);
        assert_eq!(config.fetch_max_bytes, 8 * 1024 * 1024);
        assert_eq!(config.log_level, LogLevel::Debug);
    }

    #[test]
    fn comments_blank_lines_and_sections_are_ignored() {
        let text = "\n\n   # a comment\n[broker]\n\n[storage]\n   \n# another comment\n";
        let config = BrokerConfig::parse_str(text).expect("empty settings should parse");
        assert_eq!(config, BrokerConfig::default());
    }

    #[test]
    fn inline_comments_and_quoted_strings() {
        let text = "max_connections = 64 # keep this modest\ndata_dir = \"my data #1\"\n";
        let config = BrokerConfig::parse_str(text).expect("should parse");
        assert_eq!(config.max_connections, 64);
        assert_eq!(config.data_dir, PathBuf::from("my data #1"));
    }

    #[test]
    fn later_lines_override_earlier_ones() {
        let config = BrokerConfig::parse_str("max_connections = 10\nmax_connections = 20\n")
            .expect("should parse");
        assert_eq!(config.max_connections, 20);
    }

    #[test]
    fn dotted_and_hyphenated_keys_are_accepted() {
        let text = "\
broker.bind_addr = 127.0.0.1:8000
postline.storage.segment-max-bytes = 32MiB
FETCH.FETCH_MAX_RECORDS = 25
";
        let config = BrokerConfig::parse_str(text).expect("dotted keys should parse");
        assert_eq!(config.bind_addr, "127.0.0.1:8000");
        assert_eq!(config.segment_max_bytes, 32 * 1024 * 1024);
        assert_eq!(config.fetch_max_records, 25);
        assert!(BrokerConfig::is_known_key("broker.bind_addr"));
        assert!(!BrokerConfig::is_known_key("broker.nope"));
    }

    #[test]
    fn unknown_key_is_an_error() {
        let err = BrokerConfig::parse_str("bind_adrr = 127.0.0.1:7373\n").unwrap_err();
        assert_eq!(err, ConfigError::UnknownKey("bind_adrr".to_string()));
        assert!(err.to_string().contains("bind_adrr"));
    }

    #[test]
    fn line_without_equals_is_an_error() {
        let err = BrokerConfig::parse_str("max_connections 64\n").unwrap_err();
        assert!(matches!(err, ConfigError::InvalidValue { .. }));
    }

    #[test]
    fn malformed_section_header_is_an_error() {
        let err = BrokerConfig::parse_str("[broker\nmax_connections = 4\n").unwrap_err();
        assert!(matches!(err, ConfigError::InvalidValue { .. }));
    }

    #[test]
    fn invalid_values_are_errors_with_key_and_reason() {
        for (line, key) in [
            ("default_partitions = four", "default_partitions"),
            ("max_connections = -3", "max_connections"),
            ("segment_max_bytes = 12 parsecs", "segment_max_bytes"),
            ("retention_ms = next week", "retention_ms"),
            ("log_level = chatty", "log_level"),
            ("fetch_max_records = 1.5", "fetch_max_records"),
            ("request_timeout_ms = -5s", "request_timeout_ms"),
        ] {
            let err = BrokerConfig::parse_str(line).unwrap_err();
            match err {
                ConfigError::InvalidValue { key: got, .. } => assert_eq!(got, key, "line {line:?}"),
                other => panic!("line {line:?} gave {other:?}, expected InvalidValue"),
            }
        }
    }

    #[test]
    fn byte_size_parsing_table() {
        let cases: &[(&str, u64)] = &[
            ("0", 0),
            ("512", 512),
            ("512B", 512),
            ("512 B", 512),
            ("1KiB", 1024),
            ("512KiB", 512 * 1024),
            ("64MiB", 64 * 1024 * 1024),
            ("2GiB", 2 * 1024 * 1024 * 1024),
            ("1TiB", 1024 * 1024 * 1024 * 1024),
            ("1KB", 1_000),
            ("1MB", 1_000_000),
            ("3GB", 3_000_000_000),
            ("1.5MiB", 1_572_864),
            ("0.5KiB", 512),
            ("16M", 16 * 1024 * 1024),
            ("  8 kib ", 8 * 1024),
        ];
        for (text, expected) in cases {
            assert_eq!(parse_byte_size(text).unwrap(), *expected, "input {text:?}");
        }
    }

    #[test]
    fn byte_size_parsing_rejects_bad_input() {
        for text in ["", "MiB", "-1MiB", "10XB", "1.2.3MiB", "999999999999999999999TiB"] {
            assert!(parse_byte_size(text).is_err(), "input {text:?} should fail");
        }
    }

    #[test]
    fn duration_parsing_table() {
        let cases: &[(&str, i64)] = &[
            ("0", 0),
            ("250", 250),
            ("250ms", 250),
            ("30s", 30_000),
            ("5m", 300_000),
            ("2h", 7_200_000),
            ("7d", 604_800_000),
            ("1.5s", 1_500),
            ("-1", -1),
            (" 45 s ", 45_000),
            ("90min", 5_400_000),
        ];
        for (text, expected) in cases {
            assert_eq!(parse_duration_ms(text).unwrap(), *expected, "input {text:?}");
        }
    }

    #[test]
    fn duration_parsing_rejects_bad_input() {
        for text in ["", "s", "10fortnights", "1.2.3s", "999999999999999999d"] {
            assert!(parse_duration_ms(text).is_err(), "input {text:?} should fail");
        }
    }

    #[test]
    fn config_string_round_trips() {
        let mut original = BrokerConfig::default();
        original.bind_addr = "192.168.1.10:7373".to_string();
        original.data_dir = PathBuf::from("data dir with spaces");
        original.default_partitions = 12;
        original.segment_max_bytes = 33 * 1024 * 1024 + 7;
        original.retention_ms = -1;
        original.retention_bytes = 123_456_789;
        original.fsync_every_records = 0;
        original.dead_letter_suffix = "-failed".to_string();
        original.log_level = LogLevel::Trace;
        let rendered = original.to_config_string();
        let parsed = BrokerConfig::parse_str(&rendered).expect("rendered config should parse");
        assert_eq!(parsed, original);
    }

    #[test]
    fn default_config_string_round_trips() {
        let original = BrokerConfig::default();
        let parsed = BrokerConfig::parse_str(&original.to_config_string()).unwrap();
        assert_eq!(parsed, original);
    }

    #[test]
    fn summary_lines_cover_the_settings() {
        let lines = BrokerConfig::default().summary_lines();
        let joined = lines.join("\n");
        for needle in [
            "bind_addr",
            "data_dir",
            "segment_max_bytes",
            "64.0 MiB",
            "retention",
            "log_level: info",
        ] {
            assert!(joined.contains(needle), "summary missing {needle:?}:\n{joined}");
        }
        let mut forever = BrokerConfig::default();
        forever.retention_ms = -1;
        forever.fsync_every_records = 0;
        let joined = forever.summary_lines().join("\n");
        assert!(joined.contains("keep forever"));
        assert!(joined.contains("unlimited"));
        assert!(joined.contains("only on shutdown"));
    }

    #[test]
    fn validation_rejects_each_broken_rule() {
        let cases: Vec<(&str, Box<dyn Fn(&mut BrokerConfig)>)> = vec![
            ("bind without port", Box::new(|c| c.bind_addr = "localhost".into())),
            ("bind with huge port", Box::new(|c| c.bind_addr = "localhost:70000".into())),
            ("bind with text port", Box::new(|c| c.bind_addr = "localhost:http".into())),
            ("bind with empty host", Box::new(|c| c.bind_addr = ":7373".into())),
            ("empty data dir", Box::new(|c| c.data_dir = PathBuf::new())),
            ("zero default partitions", Box::new(|c| c.default_partitions = 0)),
            ("zero max partitions", Box::new(|c| c.max_partitions = 0)),
            (
                "default above max partitions",
                Box::new(|c| {
                    c.default_partitions = 300;
                    c.max_partitions = 256;
                }),
            ),
            ("tiny segment", Box::new(|c| c.segment_max_bytes = 1024)),
            ("tiny message limit", Box::new(|c| c.max_message_bytes = 32)),
            (
                "huge message limit",
                Box::new(|c| c.max_message_bytes = 32 * 1024 * 1024),
            ),
            ("zero connections", Box::new(|c| c.max_connections = 0)),
            ("retention below minus one", Box::new(|c| c.retention_ms = -2)),
            ("empty suffix", Box::new(|c| c.dead_letter_suffix = String::new())),
            (
                "suffix without separator",
                Box::new(|c| c.dead_letter_suffix = "dead".into()),
            ),
            (
                "suffix with bad characters",
                Box::new(|c| c.dead_letter_suffix = ".dead letters!".into()),
            ),
            ("zero delivery attempts", Box::new(|c| c.max_delivery_attempts = 0)),
            (
                "base delay above max delay",
                Box::new(|c| {
                    c.redelivery_base_delay_ms = 90_000;
                    c.redelivery_max_delay_ms = 60_000;
                }),
            ),
            ("zero fetch records", Box::new(|c| c.fetch_max_records = 0)),
            ("zero fetch bytes", Box::new(|c| c.fetch_max_bytes = 0)),
        ];
        for (name, mutate) in cases {
            let mut config = BrokerConfig::default();
            mutate(&mut config);
            match config.validate() {
                Err(ConfigError::Validation(message)) => {
                    assert!(!message.is_empty(), "case {name} gave an empty message");
                }
                other => panic!("case {name} gave {other:?}, expected a validation error"),
            }
        }
    }

    #[test]
    fn validation_accepts_boundary_values() {
        let mut config = BrokerConfig::default();
        config.default_partitions = 1;
        config.max_partitions = 1;
        config.segment_max_bytes = 4096;
        config.max_message_bytes = 64;
        config.max_connections = 1;
        config.retention_ms = -1;
        config.max_delivery_attempts = 1;
        config.redelivery_base_delay_ms = 5_000;
        config.redelivery_max_delay_ms = 5_000;
        config.fetch_max_records = 1;
        config.fetch_max_bytes = 1;
        config.bind_addr = "[::1]:7373".to_string();
        assert!(config.validate().is_ok());

        config.max_message_bytes = 16 * 1024 * 1024;
        config.bind_addr = "broker-1.internal:0".to_string();
        config.dead_letter_suffix = "_failed".to_string();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn parse_str_validates_after_applying_lines() {
        // Each line parses on its own, but together they break a rule.
        let err = BrokerConfig::parse_str(
            "default_partitions = 64\nmax_partitions = 32\n",
        )
        .unwrap_err();
        assert!(matches!(err, ConfigError::Validation(_)));
    }

    #[test]
    fn set_does_not_validate_until_asked() {
        let mut config = BrokerConfig::default();
        config.set("default_partitions", "64").unwrap();
        config.set("max_partitions", "32").unwrap();
        assert!(config.validate().is_err());
        config.set("max_partitions", "128").unwrap();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn load_missing_file_reports_io_error() {
        let path = Path::new("postline-config-file-that-does-not-exist-7373.conf");
        match BrokerConfig::load(path) {
            Err(ConfigError::Io(message)) => {
                assert!(message.contains("postline-config-file-that-does-not-exist-7373.conf"));
            }
            other => panic!("expected an Io error, got {other:?}"),
        }
    }

    #[test]
    fn log_level_parsing_and_names() {
        assert_eq!(LogLevel::parse("error"), Some(LogLevel::Error));
        assert_eq!(LogLevel::parse("WARN"), Some(LogLevel::Warn));
        assert_eq!(LogLevel::parse(" warning "), Some(LogLevel::Warn));
        assert_eq!(LogLevel::parse("Info"), Some(LogLevel::Info));
        assert_eq!(LogLevel::parse("debug"), Some(LogLevel::Debug));
        assert_eq!(LogLevel::parse("trace"), Some(LogLevel::Trace));
        assert_eq!(LogLevel::parse("verbose"), None);
        assert_eq!(LogLevel::parse(""), None);
        for level in LogLevel::all() {
            assert_eq!(LogLevel::parse(level.as_str()), Some(level));
            assert_eq!(level.to_string(), level.as_str());
        }
    }

    #[test]
    fn log_level_ordering_and_allows() {
        assert!(LogLevel::Error < LogLevel::Warn);
        assert!(LogLevel::Warn < LogLevel::Info);
        assert!(LogLevel::Info < LogLevel::Debug);
        assert!(LogLevel::Debug < LogLevel::Trace);

        assert!(LogLevel::Info.allows(LogLevel::Error));
        assert!(LogLevel::Info.allows(LogLevel::Warn));
        assert!(LogLevel::Info.allows(LogLevel::Info));
        assert!(!LogLevel::Info.allows(LogLevel::Debug));
        assert!(!LogLevel::Info.allows(LogLevel::Trace));

        assert!(LogLevel::Trace.allows(LogLevel::Trace));
        assert!(LogLevel::Trace.allows(LogLevel::Error));
        assert!(LogLevel::Error.allows(LogLevel::Error));
        assert!(!LogLevel::Error.allows(LogLevel::Warn));
    }

    #[test]
    fn redelivery_delay_backs_off_and_caps() {
        let config = BrokerConfig::default();
        assert_eq!(config.redelivery_delay_ms(1), 1_000);
        assert_eq!(config.redelivery_delay_ms(2), 2_000);
        assert_eq!(config.redelivery_delay_ms(3), 4_000);
        assert_eq!(config.redelivery_delay_ms(6), 32_000);
        assert_eq!(config.redelivery_delay_ms(7), 60_000);
        assert_eq!(config.redelivery_delay_ms(100), 60_000);
        assert_eq!(config.redelivery_delay_ms(0), 1_000);
    }

    #[test]
    fn helper_predicates_and_dead_letter_topic() {
        let mut config = BrokerConfig::default();
        assert!(config.retention_enabled());
        assert!(!config.retention_bytes_enabled());
        assert_eq!(config.dead_letter_topic("orders"), "orders.dead");
        config.retention_ms = -1;
        config.retention_bytes = 1024;
        assert!(!config.retention_enabled());
        assert!(config.retention_bytes_enabled());
    }

    #[test]
    fn error_display_messages_are_readable() {
        assert_eq!(
            ConfigError::UnknownKey("nope".to_string()).to_string(),
            "unknown configuration key: nope"
        );
        let invalid = ConfigError::invalid("max_connections", "many", "expected a number");
        assert!(invalid.to_string().contains("max_connections"));
        assert!(invalid.to_string().contains("many"));
        assert!(ConfigError::Io("disk gone".to_string())
            .to_string()
            .contains("disk gone"));
        assert!(ConfigError::validation("too small")
            .to_string()
            .contains("too small"));
    }
}
