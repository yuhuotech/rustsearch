use chrono::{DateTime, Datelike, Months, NaiveDate, NaiveDateTime, TimeZone, Timelike, Utc};

/// Parses Elasticsearch-compatible date strings into UTC epoch milliseconds.
pub fn parse_date_to_millis(input: &str) -> Option<i64> {
    parse_date_to_millis_ex(input).map(|(ms, _)| ms)
}

/// Parses a date string and also returns whether it was a date-only format (`YYYY-MM-DD` / `YYYY/MM/DD`).
fn parse_date_to_millis_ex(input: &str) -> Option<(i64, bool)> {
    let s = input.trim();
    if s.is_empty() {
        return None;
    }

    // Fast reject: dates must start with a digit (4-digit year or epoch).
    let first = s.as_bytes()[0];
    if !first.is_ascii_digit() {
        return None;
    }

    // Pure numeric epoch check (only when >= 10 digits or explicit parse context).
    if s.len() >= 10 && s.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(v) = s.parse::<i64>() {
            // Heuristic: >= 10^12 is epoch millis, 10 digits is epoch seconds.
            return Some((if v >= 1_000_000_000_000 { v } else { v.checked_mul(1000)? }, false));
        }
    }

    // Minimum ISO date length is 10 ("YYYY-MM-DD").
    if s.len() < 10 {
        return None;
    }

    // 1. Full RFC3339 / ISO-8601 with timezone offset or 'Z'.
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some((dt.timestamp_millis(), false));
    }

    // 2. Common naive datetime formats treated as UTC.
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Some((Utc.from_utc_datetime(&ndt).timestamp_millis(), false));
        }
    }

    // 3. Date-only format "YYYY-MM-DD" or "YYYY/MM/DD".
    for fmt in ["%Y-%m-%d", "%Y/%m/%d"] {
        if let Ok(nd) = NaiveDate::parse_from_str(s, fmt) {
            let ndt = nd.and_hms_opt(0, 0, 0)?;
            return Some((Utc.from_utc_datetime(&ndt).timestamp_millis(), true));
        }
    }

    None
}

/// Parses Elasticsearch Date Math expressions such as `now`, `now-15m`, `now-1d/d`, `2026-01-01||+1M/d`.
pub fn parse_date_math(expr: &str, now_ms: i64, round_up: bool) -> Option<i64> {
    let s = expr.trim();
    if s.is_empty() {
        return None;
    }

    let (base_ms, math_part) = if let Some(rest) = s.strip_prefix("now") {
        (now_ms, rest)
    } else if let Some((date_str, rest)) = s.split_once("||") {
        let base = parse_date_to_millis(date_str)?;
        (base, rest)
    } else {
        let (ms, is_date_only) = parse_date_to_millis_ex(s)?;
        return if is_date_only && round_up {
            Some(ms.saturating_add(86_400_000 - 1))
        } else {
            Some(ms)
        };
    };

    let mut current = base_ms;
    let bytes = math_part.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        let op = bytes[i];
        i += 1;
        match op {
            b'+' | b'-' => {
                let sign: i64 = if op == b'+' { 1 } else { -1 };
                let num_start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                let amount: i64 = if i == num_start {
                    1
                } else {
                    math_part[num_start..i].parse().ok()?
                };
                if i >= bytes.len() {
                    return None;
                }
                let unit_start = i;
                while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
                    i += 1;
                }
                let unit = &math_part[unit_start..i];
                current = add_calendar_unit(current, unit, sign, amount)?;
            }
            b'/' => {
                let unit_start = i;
                while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
                    i += 1;
                }
                let unit = &math_part[unit_start..i];
                current = round_timestamp(current, unit, round_up)?;
            }
            _ => return None,
        }
    }

    Some(current)
}

fn add_calendar_unit(ts_ms: i64, unit: &str, sign: i64, amount: i64) -> Option<i64> {
    match unit {
        "M" | "month" | "months" => {
            let dt = DateTime::from_timestamp_millis(ts_ms)?;
            let m = u32::try_from(amount).ok()?;
            let next = if sign >= 0 {
                dt.checked_add_months(Months::new(m))?
            } else {
                dt.checked_sub_months(Months::new(m))?
            };
            Some(next.timestamp_millis())
        }
        "y" | "year" | "years" => {
            let dt = DateTime::from_timestamp_millis(ts_ms)?;
            let m = u32::try_from(amount.checked_mul(12)?).ok()?;
            let next = if sign >= 0 {
                dt.checked_add_months(Months::new(m))?
            } else {
                dt.checked_sub_months(Months::new(m))?
            };
            Some(next.timestamp_millis())
        }
        _ => {
            let delta = unit_to_millis(unit, amount)?;
            Some(ts_ms.saturating_add(sign.saturating_mul(delta)))
        }
    }
}

/// Parses Elasticsearch duration literals like `100ms`, `5s`, `15m`, `1h`, `7d`, `1w`.
pub fn parse_duration_ms(spec: &str) -> Option<i64> {
    let s = spec.trim();
    if s.is_empty() {
        return None;
    }
    let idx = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let amount: i64 = if idx == 0 { 1 } else { s[..idx].parse().ok()? };
    let unit = if idx == s.len() { "ms" } else { &s[idx..] };
    unit_to_millis(unit, amount)
}

fn unit_to_millis(unit: &str, amount: i64) -> Option<i64> {
    let factor: i64 = match unit {
        "ms" => 1,
        "s" | "sec" | "second" | "seconds" => 1_000,
        "m" | "min" | "minute" | "minutes" => 60_000,
        "h" | "H" | "hour" | "hours" => 3_600_000,
        "d" | "day" | "days" => 86_400_000,
        "w" | "week" | "weeks" => 7 * 86_400_000,
        "M" | "month" | "months" => 30 * 86_400_000,
        "y" | "year" | "years" => 365 * 86_400_000,
        _ => return None,
    };
    amount.checked_mul(factor)
}

fn round_timestamp(ts_ms: i64, unit: &str, round_up: bool) -> Option<i64> {
    let dt = DateTime::from_timestamp_millis(ts_ms)?;
    match unit {
        "s" | "sec" | "second" => {
            let f = dt.with_nanosecond(0)?;
            let base = f.timestamp_millis();
            Some(if round_up { base + 999 } else { base })
        }
        "m" | "min" | "minute" => {
            let f = dt.with_second(0)?.with_nanosecond(0)?;
            let base = f.timestamp_millis();
            Some(if round_up { base + 60_000 - 1 } else { base })
        }
        "h" | "H" | "hour" => {
            let f = dt.with_minute(0)?.with_second(0)?.with_nanosecond(0)?;
            let base = f.timestamp_millis();
            Some(if round_up { base + 3_600_000 - 1 } else { base })
        }
        "d" | "day" => {
            let f = dt
                .with_hour(0)?
                .with_minute(0)?
                .with_second(0)?
                .with_nanosecond(0)?;
            let base = f.timestamp_millis();
            Some(if round_up { base + 86_400_000 - 1 } else { base })
        }
        "w" | "week" => {
            // ISO week starts on Monday 00:00:00.000 UTC
            let days_from_mon = dt.weekday().num_days_from_monday() as i64;
            let day_start = dt
                .with_hour(0)?
                .with_minute(0)?
                .with_second(0)?
                .with_nanosecond(0)?
                .timestamp_millis();
            let week_start = day_start - days_from_mon * 86_400_000;
            Some(if round_up {
                week_start + 7 * 86_400_000 - 1
            } else {
                week_start
            })
        }
        "M" | "month" => {
            let start = dt
                .with_day(1)?
                .with_hour(0)?
                .with_minute(0)?
                .with_second(0)?
                .with_nanosecond(0)?;
            if round_up {
                let next_month = start.checked_add_months(Months::new(1))?;
                Some(next_month.timestamp_millis() - 1)
            } else {
                Some(start.timestamp_millis())
            }
        }
        "y" | "year" => {
            let start = dt
                .with_month(1)?
                .with_day(1)?
                .with_hour(0)?
                .with_minute(0)?
                .with_second(0)?
                .with_nanosecond(0)?;
            if round_up {
                let next_year = start.checked_add_months(Months::new(12))?;
                Some(next_year.timestamp_millis() - 1)
            } else {
                Some(start.timestamp_millis())
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_date_parsing_and_math() {
        let ts = parse_date_to_millis("2026-12-12T10:00:00Z").unwrap();
        let ts_naive = parse_date_to_millis("2026-12-12 10:00:00").unwrap();
        assert_eq!(ts, ts_naive);

        assert_eq!(parse_date_math("now-1h", ts, false), Some(ts - 3_600_000));
        assert_eq!(
            parse_date_math("2026-12-12T10:00:00Z||+30m", ts, false),
            Some(ts + 1_800_000)
        );
        assert_eq!(parse_duration_ms("5m"), Some(300_000));
        assert!(parse_date_to_millis("hello world").is_none());
    }

    #[test]
    fn test_date_math_calendar_months_weeks_and_round_up() {
        // 1. Jan round-up must include Jan 31 23:59:59.999Z (not Jan 30!)
        let jan_end = parse_date_math("2026-01-15||/M", 0, true).unwrap();
        assert_eq!(
            jan_end,
            parse_date_to_millis("2026-01-31T23:59:59.999Z").unwrap(),
            "Jan /M round_up missed Jan 31"
        );

        // 2. Feb round-up must stop at Feb 28 23:59:59.999Z (not leak into March!)
        let feb_end = parse_date_math("2026-02-10||/M", 0, true).unwrap();
        assert_eq!(
            feb_end,
            parse_date_to_millis("2026-02-28T23:59:59.999Z").unwrap(),
            "Feb /M round_up leaked into March"
        );

        // 3. Leap year 2024 round-up must include Dec 31 23:59:59.999Z
        let leap_end = parse_date_math("2024-06-01||/y", 0, true).unwrap();
        assert_eq!(
            leap_end,
            parse_date_to_millis("2024-12-31T23:59:59.999Z").unwrap(),
            "Leap year /y round_up missed Dec 31"
        );

        // 4. Week rounding `/w` must be supported
        assert!(parse_date_math("2026-01-15||/w", 0, false).is_some());

        // 5. Pure date string with round_up=true (e.g. range lte: "2026-01-15") -> end of day
        let day_end = parse_date_math("2026-01-15", 0, true).unwrap();
        assert_eq!(
            day_end,
            parse_date_to_millis("2026-01-15T23:59:59.999Z").unwrap(),
            "pure date with round_up=true did not round to end of day"
        );
    }
}

#[cfg(test)]
#[path = "date_tests.rs"]
mod date_tests;
