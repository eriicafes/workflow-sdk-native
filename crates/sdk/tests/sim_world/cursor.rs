//! world-local's page cursors, `"<ISO 8601 time>|<id>"`.

use workflow_native_protocol::time::Timestamp;

/// Encodes a cursor after the item created at `at` with `id`.
pub(crate) fn encode(at: Timestamp, id: &str) -> String {
    format!("{}|{id}", iso(at))
}

/// Decodes a cursor into its time and ID. A time that does not parse is
/// `None`, which no item follows, as JavaScript's `NaN` compares.
pub(crate) fn decode(cursor: &str) -> (Option<Timestamp>, Option<&str>) {
    let (time, id) = cursor.split_once('|').unwrap_or((cursor, ""));
    (parse_iso(time), Some(id).filter(|id| !id.is_empty()))
}

/// Formats a time as JavaScript's `Date.toISOString` does.
fn iso(at: Timestamp) -> String {
    let ms = at.0;
    let days = ms.div_euclid(86_400_000);
    let of_day = ms.rem_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        of_day / 3_600_000,
        of_day / 60_000 % 60,
        of_day / 1000 % 60,
        of_day % 1000
    )
}

/// Parses a time `iso` formats.
fn parse_iso(text: &str) -> Option<Timestamp> {
    let bytes = text.as_bytes();
    if bytes.len() != 24 || &text[23..] != "Z" {
        return None;
    }
    let field = |from: usize, to: usize| text.get(from..to)?.parse::<i64>().ok();
    let separators = [
        (4, b'-'),
        (7, b'-'),
        (10, b'T'),
        (13, b':'),
        (16, b':'),
        (19, b'.'),
    ];
    if separators.iter().any(|(at, byte)| bytes[*at] != *byte) {
        return None;
    }
    let days = days_from_civil(field(0, 4)?, field(5, 7)?, field(8, 10)?);
    let ms = field(11, 13)? * 3_600_000
        + field(14, 16)? * 60_000
        + field(17, 19)? * 1000
        + field(20, 23)?;
    Some(Timestamp(days * 86_400_000 + ms))
}

// Howard Hinnant's days-from-civil and its inverse.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_as_javascript() {
        assert_eq!(
            encode(Timestamp(1_742_984_105_076), "evnt_1"),
            "2025-03-26T10:15:05.076Z|evnt_1"
        );
        assert_eq!(iso(Timestamp(0)), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso(Timestamp(951_782_400_000)), "2000-02-29T00:00:00.000Z");
    }

    #[test]
    fn parses_what_it_formats() {
        for ms in [0, 951_782_400_000, 1_742_984_105_076, 4_102_444_799_999] {
            assert_eq!(parse_iso(&iso(Timestamp(ms))), Some(Timestamp(ms)));
        }
        assert_eq!(decode("x|evnt_1"), (None, Some("evnt_1")));
        assert_eq!(
            decode("1970-01-01T00:00:00.000Z|"),
            (Some(Timestamp(0)), None)
        );
    }
}
