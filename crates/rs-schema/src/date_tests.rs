use super::*;

#[test]
fn test_parse_date_to_millis_all_formats_and_errors() {
    // Empty and whitespace
    assert_eq!(parse_date_to_millis(""), None);
    assert_eq!(parse_date_to_millis("   \t\n "), None);

    // Non-digit start
    assert_eq!(parse_date_to_millis("not-a-date"), None);
    assert_eq!(parse_date_to_millis("-2026-01-01"), None);

    // Pure numeric epoch seconds (10 digits) and millis (>= 10^12)
    assert_eq!(
        parse_date_to_millis("1700000000"),
        Some(1_700_000_000_000)
    );
    assert_eq!(
        parse_date_to_millis("1700000000123"),
        Some(1_700_000_000_123)
    );
    // Overflowing integer string falls through to date parsing and returns None
    assert_eq!(
        parse_date_to_millis("99999999999999999999999999"),
        None
    );

    // Too short (< 10 chars)
    assert_eq!(parse_date_to_millis("2026-01"), None);
    assert_eq!(parse_date_to_millis("123456789"), None);

    // RFC3339 with Z, timezone offset, and fractional seconds
    let base = parse_date_to_millis("2026-06-15T08:30:45Z").unwrap();
    assert_eq!(
        parse_date_to_millis("2026-06-15T16:30:45+08:00"),
        Some(base)
    );
    assert_eq!(
        parse_date_to_millis("2026-06-15T08:30:45.250Z"),
        Some(base + 250)
    );

    // All naive datetime formats
    assert_eq!(
        parse_date_to_millis("2026-06-15T08:30:45.250"),
        Some(base + 250)
    );
    assert_eq!(
        parse_date_to_millis("2026-06-15 08:30:45.250"),
        Some(base + 250)
    );
    assert_eq!(parse_date_to_millis("2026-06-15T08:30:45"), Some(base));
    assert_eq!(parse_date_to_millis("2026-06-15 08:30:45"), Some(base));
    assert_eq!(parse_date_to_millis("2026/06/15 08:30:45"), Some(base));
    assert_eq!(parse_date_to_millis("2026/06/15T08:30:45"), Some(base));

    // Date-only formats
    let day = parse_date_to_millis("2026-06-15T00:00:00Z").unwrap();
    assert_eq!(parse_date_to_millis("2026-06-15"), Some(day));
    assert_eq!(parse_date_to_millis("2026/06/15"), Some(day));

    // Invalid calendar dates (>= 10 chars, starts with digit)
    assert_eq!(parse_date_to_millis("2026-13-01"), None);
    assert_eq!(parse_date_to_millis("2026-02-30"), None);
    assert_eq!(parse_date_to_millis("2026-06-15-garbage"), None);
}

#[test]
fn test_parse_date_math_expressions_and_calendar_units() {
    let now = parse_date_to_millis("2026-03-15T14:25:36.456Z").unwrap();

    // Empty / whitespace
    assert_eq!(parse_date_math("", now, false), None);
    assert_eq!(parse_date_math("   ", now, false), None);

    // Pure `now`
    assert_eq!(parse_date_math("now", now, false), Some(now));

    // Implicit amount = 1 (e.g. `now+d`, `now-h`)
    assert_eq!(
        parse_date_math("now+d", now, false),
        Some(now + 86_400_000)
    );
    assert_eq!(
        parse_date_math("now-h", now, false),
        Some(now - 3_600_000)
    );

    // Missing unit after +/- or invalid operator
    assert_eq!(parse_date_math("now+", now, false), None);
    assert_eq!(parse_date_math("now+5", now, false), None);
    assert_eq!(parse_date_math("now*2d", now, false), None);
    assert_eq!(parse_date_math("now+2q", now, false), None);
    assert_eq!(parse_date_math("bad-date||+1d", now, false), None);

    // Calendar months (+/- M, month, months)
    let jan31 = parse_date_to_millis("2026-01-31T10:00:00Z").unwrap();
    assert_eq!(
        parse_date_math("2026-01-31T10:00:00Z||+1M", now, false),
        parse_date_to_millis("2026-02-28T10:00:00Z")
    );
    assert_eq!(
        parse_date_math("2026-03-31T10:00:00Z||-1month", now, false),
        parse_date_to_millis("2026-02-28T10:00:00Z")
    );
    assert_eq!(
        parse_date_math("2026-01-31T10:00:00Z||+2months", now, false),
        parse_date_to_millis("2026-03-31T10:00:00Z")
    );
    assert_eq!(
        parse_date_math("now-1M", jan31, false),
        parse_date_to_millis("2025-12-31T10:00:00Z")
    );

    // Calendar years (+/- y, year, years) including leap day clamp
    assert_eq!(
        parse_date_math("2024-02-29T12:00:00Z||+1y", now, false),
        parse_date_to_millis("2025-02-28T12:00:00Z")
    );
    assert_eq!(
        parse_date_math("2024-02-29T12:00:00Z||-1year", now, false),
        parse_date_to_millis("2023-02-28T12:00:00Z")
    );
    assert_eq!(
        parse_date_math("2024-02-29T12:00:00Z||+4years", now, false),
        parse_date_to_millis("2028-02-29T12:00:00Z")
    );

    // Pure non-date-only string with round_up=true should NOT add 1 day
    assert_eq!(
        parse_date_math("2026-03-15T14:25:36Z", now, true),
        parse_date_to_millis("2026-03-15T14:25:36Z")
    );
    // Pure date-only string with round_up=false stays at start of day
    assert_eq!(
        parse_date_math("2026-03-15", now, false),
        parse_date_to_millis("2026-03-15T00:00:00Z")
    );
    // Slash date-only with round_up=true rounds to end of day
    assert_eq!(
        parse_date_math("2026/03/15", now, true),
        parse_date_to_millis("2026-03-15T23:59:59.999Z")
    );
}

#[test]
fn test_parse_date_math_rounding_all_units_up_and_down() {
    // 2026-03-18 is a Wednesday (Mon=16, Sun=22)
    let ts = parse_date_to_millis("2026-03-18T14:25:36.456Z").unwrap();

    // Second rounding (/s, /sec, /second)
    assert_eq!(
        parse_date_math("now/s", ts, false),
        parse_date_to_millis("2026-03-18T14:25:36.000Z")
    );
    assert_eq!(
        parse_date_math("now/second", ts, true),
        parse_date_to_millis("2026-03-18T14:25:36.999Z")
    );

    // Minute rounding (/m, /min, /minute)
    assert_eq!(
        parse_date_math("now/m", ts, false),
        parse_date_to_millis("2026-03-18T14:25:00.000Z")
    );
    assert_eq!(
        parse_date_math("now/minute", ts, true),
        parse_date_to_millis("2026-03-18T14:25:59.999Z")
    );

    // Hour rounding (/h, /H, /hour)
    assert_eq!(
        parse_date_math("now/h", ts, false),
        parse_date_to_millis("2026-03-18T14:00:00.000Z")
    );
    assert_eq!(
        parse_date_math("now/H", ts, true),
        parse_date_to_millis("2026-03-18T14:59:59.999Z")
    );

    // Day rounding (/d, /day)
    assert_eq!(
        parse_date_math("now/d", ts, false),
        parse_date_to_millis("2026-03-18T00:00:00.000Z")
    );
    assert_eq!(
        parse_date_math("now/day", ts, true),
        parse_date_to_millis("2026-03-18T23:59:59.999Z")
    );

    // Week rounding (/w, /week) - ISO Monday..Sunday
    assert_eq!(
        parse_date_math("now/w", ts, false),
        parse_date_to_millis("2026-03-16T00:00:00.000Z")
    );
    assert_eq!(
        parse_date_math("now/week", ts, true),
        parse_date_to_millis("2026-03-22T23:59:59.999Z")
    );

    // Month rounding (/M, /month)
    assert_eq!(
        parse_date_math("now/M", ts, false),
        parse_date_to_millis("2026-03-01T00:00:00.000Z")
    );
    assert_eq!(
        parse_date_math("now/month", ts, true),
        parse_date_to_millis("2026-03-31T23:59:59.999Z")
    );

    // Year rounding (/y, /year)
    assert_eq!(
        parse_date_math("now/y", ts, false),
        parse_date_to_millis("2026-01-01T00:00:00.000Z")
    );
    assert_eq!(
        parse_date_math("now/year", ts, true),
        parse_date_to_millis("2026-12-31T23:59:59.999Z")
    );

    // Unknown rounding unit
    assert_eq!(parse_date_math("now/q", ts, false), None);
    assert_eq!(parse_date_math("now/", ts, false), None);

    // Chained math + rounding
    assert_eq!(
        parse_date_math("2026-03-18T14:25:36Z||-1d+2h/h", ts, false),
        parse_date_to_millis("2026-03-17T16:00:00Z")
    );
}

#[test]
fn test_parse_duration_ms_all_units_and_errors() {
    assert_eq!(parse_duration_ms(""), None);
    assert_eq!(parse_duration_ms("   "), None);
    assert_eq!(parse_duration_ms("250"), Some(250));
    assert_eq!(parse_duration_ms("100ms"), Some(100));
    assert_eq!(parse_duration_ms("s"), Some(1_000));
    assert_eq!(parse_duration_ms("5sec"), Some(5_000));
    assert_eq!(parse_duration_ms("2seconds"), Some(2_000));
    assert_eq!(parse_duration_ms("3min"), Some(180_000));
    assert_eq!(parse_duration_ms("1minutes"), Some(60_000));
    assert_eq!(parse_duration_ms("2H"), Some(7_200_000));
    assert_eq!(parse_duration_ms("1hours"), Some(3_600_000));
    assert_eq!(parse_duration_ms("2days"), Some(2 * 86_400_000));
    assert_eq!(parse_duration_ms("1w"), Some(7 * 86_400_000));
    assert_eq!(parse_duration_ms("2weeks"), Some(14 * 86_400_000));
    assert_eq!(parse_duration_ms("1M"), Some(30 * 86_400_000));
    assert_eq!(parse_duration_ms("1year"), Some(365 * 86_400_000));
    assert_eq!(parse_duration_ms("10bogus"), None);
}
