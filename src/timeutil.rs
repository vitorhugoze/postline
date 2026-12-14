//! Small time helpers: wall-clock milliseconds and timestamp formatting.
//!
//! postline stores timestamps as milliseconds since the Unix epoch.
//! This module converts between that representation and a human
//! readable UTC string without any external date library.

use std::time::{SystemTime, UNIX_EPOCH};

/// Current wall-clock time in milliseconds since the Unix epoch.
///
/// Returns 0 if the system clock is set before the epoch, which keeps
/// the function total and avoids panics in odd environments.
pub fn now_ms() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as i64,
        Err(_) => 0,
    }
}

/// Milliseconds in one second.
pub const MS_PER_SECOND: i64 = 1_000;
/// Milliseconds in one minute.
pub const MS_PER_MINUTE: i64 = 60 * MS_PER_SECOND;
/// Milliseconds in one hour.
pub const MS_PER_HOUR: i64 = 60 * MS_PER_MINUTE;
/// Milliseconds in one day.
pub const MS_PER_DAY: i64 = 24 * MS_PER_HOUR;

/// Broken-down UTC date and time for a millisecond timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DateTimeParts {
    /// Four-digit year (proleptic Gregorian calendar).
    pub year: i64,
    /// Month, 1..=12.
    pub month: u32,
    /// Day of month, 1..=31.
    pub day: u32,
    /// Hour, 0..=23.
    pub hour: u32,
    /// Minute, 0..=59.
    pub minute: u32,
    /// Second, 0..=59.
    pub second: u32,
    /// Millisecond within the second, 0..=999.
    pub millisecond: u32,
}

/// Split a millisecond timestamp into UTC calendar parts.
///
/// Uses the civil-from-days algorithm, which is exact for the full
/// range of dates this system will ever see, including dates before
/// the epoch.
pub fn split_timestamp_ms(timestamp_ms: i64) -> DateTimeParts {
    let days = timestamp_ms.div_euclid(MS_PER_DAY);
    let day_ms = timestamp_ms.rem_euclid(MS_PER_DAY);

    // Civil from days (Howard Hinnant's algorithm, public domain math).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_prime + 2) / 5 + 1) as u32;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    } as u32;
    let year = if month <= 2 { year + 1 } else { year };

    DateTimeParts {
        year,
        month,
        day,
        hour: (day_ms / MS_PER_HOUR) as u32,
        minute: ((day_ms % MS_PER_HOUR) / MS_PER_MINUTE) as u32,
        second: ((day_ms % MS_PER_MINUTE) / MS_PER_SECOND) as u32,
        millisecond: (day_ms % MS_PER_SECOND) as u32,
    }
}

/// Join UTC calendar parts back into a millisecond timestamp.
///
/// Inverse of [`split_timestamp_ms`]. Inputs are not range-checked;
/// out-of-range fields simply roll over arithmetically.
pub fn join_timestamp_ms(parts: &DateTimeParts) -> i64 {
    let year = if parts.month <= 2 {
        parts.year - 1
    } else {
        parts.year
    };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let month_prime = if parts.month > 2 {
        parts.month as i64 - 3
    } else {
        parts.month as i64 + 9
    };
    let day_of_year = (153 * month_prime + 2) / 5 + parts.day as i64 - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    days * MS_PER_DAY
        + parts.hour as i64 * MS_PER_HOUR
        + parts.minute as i64 * MS_PER_MINUTE
        + parts.second as i64 * MS_PER_SECOND
        + parts.millisecond as i64
}

/// Format a timestamp as `YYYY-MM-DD HH:MM:SS.mmm` in UTC.
pub fn format_timestamp_ms(timestamp_ms: i64) -> String {
    let p = split_timestamp_ms(timestamp_ms);
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03}",
        p.year, p.month, p.day, p.hour, p.minute, p.second, p.millisecond
    )
}

/// Format a timestamp as `YYYY-MM-DD` in UTC.
pub fn format_date_ms(timestamp_ms: i64) -> String {
    let p = split_timestamp_ms(timestamp_ms);
    format!("{:04}-{:02}-{:02}", p.year, p.month, p.day)
}

/// Format a timestamp as `HH:MM:SS` in UTC.
pub fn format_time_ms(timestamp_ms: i64) -> String {
    let p = split_timestamp_ms(timestamp_ms);
    format!("{:02}:{:02}:{:02}", p.hour, p.minute, p.second)
}

/// Whether a year is a leap year in the Gregorian calendar.
pub fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// Number of days in a month, or 0 for an invalid month number.
pub fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Human description of an age in milliseconds, for status output.
///
/// Examples: `just now`, `5s ago`, `3m ago`, `2h ago`, `4d ago`.
/// Negative ages (timestamps in the future) read as `in the future`.
pub fn describe_age_ms(age_ms: i64) -> String {
    if age_ms < 0 {
        return "in the future".to_string();
    }
    if age_ms < MS_PER_SECOND {
        return "just now".to_string();
    }
    if age_ms < MS_PER_MINUTE {
        return format!("{}s ago", age_ms / MS_PER_SECOND);
    }
    if age_ms < MS_PER_HOUR {
        return format!("{}m ago", age_ms / MS_PER_MINUTE);
    }
    if age_ms < MS_PER_DAY {
        return format!("{}h ago", age_ms / MS_PER_HOUR);
    }
    format!("{}d ago", age_ms / MS_PER_DAY)
}

/// Deadline helper: has `now_ms` reached `start_ms + timeout_ms`?
pub fn deadline_passed(start_ms: i64, timeout_ms: i64, now_ms: i64) -> bool {
    now_ms >= start_ms.saturating_add(timeout_ms)
}

/// Milliseconds remaining until a deadline, never negative.
pub fn remaining_ms(start_ms: i64, timeout_ms: i64, now_ms: i64) -> i64 {
    (start_ms.saturating_add(timeout_ms) - now_ms).max(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_splits_to_1970() {
        let parts = split_timestamp_ms(0);
        assert_eq!(parts.year, 1970);
        assert_eq!(parts.month, 1);
        assert_eq!(parts.day, 1);
        assert_eq!(parts.hour, 0);
        assert_eq!(format_timestamp_ms(0), "1970-01-01 00:00:00.000");
    }

    #[test]
    fn known_timestamp_formats() {
        // 2026-12-13 12:00:00 UTC
        let parts = DateTimeParts {
            year: 2026,
            month: 12,
            day: 13,
            hour: 12,
            minute: 0,
            second: 0,
            millisecond: 0,
        };
        let ms = join_timestamp_ms(&parts);
        assert_eq!(format_timestamp_ms(ms), "2026-12-13 12:00:00.000");
        assert_eq!(split_timestamp_ms(ms), parts);
    }

    #[test]
    fn round_trip_many_dates() {
        for year in [1900, 1969, 1970, 1999, 2000, 2024, 2026, 2100] {
            for month in 1..=12 {
                let parts = DateTimeParts {
                    year,
                    month,
                    day: 15,
                    hour: 6,
                    minute: 30,
                    second: 45,
                    millisecond: 123,
                };
                let ms = join_timestamp_ms(&parts);
                assert_eq!(split_timestamp_ms(ms), parts, "failed for {parts:?}");
            }
        }
    }

    #[test]
    fn leap_year_rules() {
        assert!(is_leap_year(2000));
        assert!(is_leap_year(2024));
        assert!(!is_leap_year(1900));
        assert!(!is_leap_year(2026));
        assert_eq!(days_in_month(2024, 2), 29);
        assert_eq!(days_in_month(2026, 2), 28);
        assert_eq!(days_in_month(2026, 13), 0);
    }

    #[test]
    fn age_descriptions() {
        assert_eq!(describe_age_ms(-5), "in the future");
        assert_eq!(describe_age_ms(10), "just now");
        assert_eq!(describe_age_ms(5_000), "5s ago");
        assert_eq!(describe_age_ms(3 * MS_PER_MINUTE), "3m ago");
        assert_eq!(describe_age_ms(2 * MS_PER_HOUR), "2h ago");
        assert_eq!(describe_age_ms(4 * MS_PER_DAY), "4d ago");
    }

    #[test]
    fn deadlines() {
        assert!(!deadline_passed(1_000, 500, 1_499));
        assert!(deadline_passed(1_000, 500, 1_500));
        assert_eq!(remaining_ms(1_000, 500, 1_200), 300);
        assert_eq!(remaining_ms(1_000, 500, 9_999), 0);
    }

    #[test]
    fn now_is_positive() {
        assert!(now_ms() > 1_600_000_000_000);
    }
}
