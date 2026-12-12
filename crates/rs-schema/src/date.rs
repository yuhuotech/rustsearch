use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, TimeZone, Timelike, Utc};

/// Parses Elasticsearch-compatible date strings into UTC epoch milliseconds.
pub fn parse_date_to_millis(input: &str) -> Option<i64> {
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
            return Some(if v >= 1_000_000_000_000 { v } else { v * 1000 });
        }
    }

    // Minimum ISO date length is 10 ("YYYY-MM-DD").
    if s.len() < 10 {
        return None;
    }

    // 1. Full RFC3339 / ISO-8601 with timezone offset or 'Z'.
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(dt.timestamp_millis());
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
            return Some(Utc.from_utc_datetime(&ndt).timestamp_millis());
        }
    }

    // 3. Date-only format "YYYY-MM-DD" or "YYYY/MM/DD".
    for fmt in ["%Y-%m-%d", "%Y/%m/%d"] {
        if let Ok(nd) = NaiveDate::parse_from_str(s, fmt) {
            let ndt = nd.and_hms_opt(0, 0, 0)?;
            return Some(Utc.from_utc_datetime(&ndt).timestamp_millis());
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
        return parse_date_to_millis(s);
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
                let delta = unit_to_millis(unit, amount)?;
                current = current.saturating_add(sign.saturating_mul(delta));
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
        "s" | "sec" | "second" => 1_000,
        "m" | "min" | "minute" => 60_000,
        "h" | "H" | "hour" => 3_600_000,
        "d" | "day" => 86_400_000,
        "w" | "week" => 7 * 86_400_000,
        "M" | "month" => 30 * 86_400_000,
        "y" | "year" => 365 * 86_400_000,
        _ => return None,
    };
    amount.checked_mul(factor)
}

fn round_timestamp(ts_ms: i64, unit: &str, round_up: bool) -> Option<i64> {
    let dt = DateTime::from_timestamp_millis(ts_ms)?;
    let floored = match unit {
        "s" => dt.with_nanosecond(0)?,
        "m" => dt.with_second(0)?.with_nanosecond(0)?,
        "h" | "H" => dt.with_minute(0)?.with_second(0)?.with_nanosecond(0)?,
        "d" => dt
            .with_hour(0)?
            .with_minute(0)?
            .with_second(0)?
            .with_nanosecond(0)?,
        "M" => dt
            .with_day(1)?
            .with_hour(0)?
            .with_minute(0)?
            .with_second(0)?
            .with_nanosecond(0)?,
        "y" => dt
            .with_month(1)?
            .with_day(1)?
            .with_hour(0)?
            .with_minute(0)?
            .with_second(0)?
            .with_nanosecond(0)?,
        _ => return None,
    };
    let floor_ms = floored.timestamp_millis();
    if round_up {
        let step = unit_to_millis(unit, 1)?;
        Some(floor_ms + step - 1)
    } else {
        Some(floor_ms)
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
}
