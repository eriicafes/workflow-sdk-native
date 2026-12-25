//! Timestamps.
//!
//! A time crosses the boundary in one encoding, shared with World Remote:
//!
//! - In CBOR it is written as a tag 1 time (epoch seconds), as `cbor-x`
//!   writes a JavaScript `Date`, while [`date_tags`] is on, as the core's
//!   CBOR codec turns it on. Elsewhere it is an integer of Unix milliseconds.
//! - In JSON it is an integer of Unix milliseconds.
//! - Readers accept every form a World hands over: an integer, a float with
//!   no fractional part (`cbor-x` writes integers past 32 bits as floats),
//!   RFC 3339 text (a JSON `Date`, and World Remote's tag 0 times once the
//!   codec drops the tag) and epoch milliseconds the codec read from a tag 1
//!   time.
//!
//! The few times the Workflow SDK keeps as numbers, such as a queue
//! message's `stepCreatedAt`, are written as integers in every format
//! ([`number`]).

use std::cell::Cell;
use std::fmt;

use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A point in time in Unix milliseconds, the resolution the Workflow SDK
/// records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(pub i64);

impl Timestamp {
    /// Returns the timestamp `millis` milliseconds after this one.
    pub fn add_millis(self, millis: i64) -> Self {
        Self(self.0.saturating_add(millis))
    }

    /// Parses an RFC 3339 time, such as `2025-03-26T10:15:05.076Z`, dropping
    /// digits past milliseconds.
    pub fn parse_rfc3339(text: &str) -> Option<Self> {
        let bytes = text.as_bytes();
        if bytes.len() < 19 || bytes[4] != b'-' || bytes[7] != b'-' || bytes[13] != b':' {
            return None;
        }
        if !matches!(bytes[10], b'T' | b't' | b' ') || bytes[16] != b':' {
            return None;
        }
        let year = digits(&text[0..4])?;
        let month = digits(&text[5..7])?;
        let day = digits(&text[8..10])?;
        let hour = digits(&text[11..13])?;
        let minute = digits(&text[14..16])?;
        let second = digits(&text[17..19])?;
        let mut rest = &text[19..];
        let mut millis = 0;
        if let Some(fraction) = rest.strip_prefix('.') {
            let count = fraction.bytes().take_while(u8::is_ascii_digit).count();
            if count == 0 {
                return None;
            }
            for (i, digit) in fraction[..count.min(3)].bytes().enumerate() {
                millis += i64::from(digit - b'0') * [100, 10, 1][i];
            }
            rest = &fraction[count..];
        }
        let offset = match rest {
            "Z" | "z" => 0,
            _ => {
                let sign = match rest.as_bytes().first()? {
                    b'+' => 1,
                    b'-' => -1,
                    _ => return None,
                };
                if rest.len() != 6 || rest.as_bytes()[3] != b':' {
                    return None;
                }
                sign * (digits(&rest[1..3])? * 60 + digits(&rest[4..6])?)
            }
        };
        if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 {
            return None;
        }
        let seconds =
            days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second
                - offset * 60;
        Some(Self(seconds * 1000 + millis))
    }

    /// Formats the time as JavaScript's `Date.prototype.toISOString` does:
    /// `2025-03-26T10:15:05.076Z`, with a signed six-digit year outside
    /// 0 to 9999.
    pub fn to_iso_string(self) -> String {
        let millis = self.0.rem_euclid(1000);
        let seconds = self.0.div_euclid(1000);
        let days = seconds.div_euclid(86_400);
        let of_day = seconds.rem_euclid(86_400);
        let (year, month, day) = civil_from_days(days);
        let year = if (0..=9999).contains(&year) {
            format!("{year:04}")
        } else {
            format!("{}{:06}", if year < 0 { '-' } else { '+' }, year.abs())
        };
        format!(
            "{year}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{millis:03}Z",
            of_day / 3600,
            of_day % 3600 / 60,
            of_day % 60
        )
    }
}

/// A span of time in milliseconds. Like [`Timestamp`], it also reads from a
/// float with no fractional part.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct Millis(pub u64);

thread_local! {
    static DATE_TAGS: Cell<bool> = const { Cell::new(false) };
    static DATE_PENDING: Cell<bool> = const { Cell::new(false) };
}

/// Runs `encode` with tag 1 times on: each [`Timestamp`] it serializes in a
/// binary format is written as epoch seconds, after the codec's writer has
/// written the tag that [`take_date_tag`] reports. The core's CBOR codec
/// writes its messages this way, so a JavaScript host decodes them to
/// `Date`s.
pub fn date_tags<R>(encode: impl FnOnce() -> R) -> R {
    let outer = DATE_TAGS.replace(true);
    let result = encode();
    DATE_TAGS.set(outer);
    DATE_PENDING.set(false);
    result
}

/// Reports, once, that the value about to be written is a time whose tag 1
/// the writer writes first. A codec's writer calls it before each write while
/// [`date_tags`] is on.
pub fn take_date_tag() -> bool {
    DATE_PENDING.replace(false)
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() || !DATE_TAGS.get() {
            return serializer.serialize_i64(self.0);
        }
        DATE_PENDING.set(true);
        if self.0 % 1000 == 0 {
            serializer.serialize_i64(self.0 / 1000)
        } else {
            serializer.serialize_f64(self.0 as f64 / 1000.0)
        }
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = deserializer.deserialize_any(Milliseconds { text: true })?;
        i64::try_from(value)
            .map(Timestamp)
            .map_err(|_| de::Error::custom("timestamp out of range"))
    }
}

impl<'de> Deserialize<'de> for Millis {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = deserializer.deserialize_any(Milliseconds { text: false })?;
        u64::try_from(value)
            .map(Millis)
            .map_err(|_| de::Error::custom("milliseconds out of range"))
    }
}

/// Writes a time the Workflow SDK keeps as a number of Unix milliseconds as
/// an integer in every format, and reads it as any [`Timestamp`]. For
/// `Option<Timestamp>` fields, with `#[serde(with = "crate::time::number")]`.
pub mod number {
    use super::Timestamp;
    use serde::{Deserialize, Deserializer, Serializer};

    /// Writes the time as an integer.
    pub fn serialize<S: Serializer>(
        time: &Option<Timestamp>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match time {
            Some(time) => serializer.serialize_some(&time.0),
            None => serializer.serialize_none(),
        }
    }

    /// Reads the time as any [`Timestamp`].
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Timestamp>, D::Error> {
        Option::<Timestamp>::deserialize(deserializer)
    }
}

/// Writes a time the Workflow SDK keeps as a number of Unix milliseconds as
/// an integer in every format, and reads it as any [`Timestamp`]. For
/// `Timestamp` fields, with `#[serde(with = "crate::time::required_number")]`.
pub mod required_number {
    use super::Timestamp;
    use serde::{Deserialize, Deserializer, Serializer};

    /// Writes the time as an integer.
    pub fn serialize<S: Serializer>(time: &Timestamp, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_i64(time.0)
    }

    /// Reads the time as any [`Timestamp`].
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Timestamp, D::Error> {
        Timestamp::deserialize(deserializer)
    }
}

/// Reads milliseconds from an integer, from a float with no fractional part
/// within the range a float holds exactly, and, for a time, from RFC 3339
/// text.
struct Milliseconds {
    text: bool,
}

impl Visitor<'_> for Milliseconds {
    type Value = i128;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.text {
            f.write_str("a time as milliseconds or RFC 3339 text")
        } else {
            f.write_str("milliseconds as an integer")
        }
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<i128, E> {
        Ok(v.into())
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<i128, E> {
        Ok(v.into())
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<i128, E> {
        const EXACT: f64 = 9_007_199_254_740_992.0; // 2^53
        if v.fract() == 0.0 && v.abs() <= EXACT {
            Ok(v as i128)
        } else {
            Err(E::invalid_value(de::Unexpected::Float(v), &self))
        }
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<i128, E> {
        match Timestamp::parse_rfc3339(v) {
            Some(time) if self.text => Ok(time.0.into()),
            _ => Err(E::invalid_value(de::Unexpected::Str(v), &self)),
        }
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date, by Howard Hinnant's
/// `days_from_civil`.
pub fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month_index = (month + 9) % 12;
    let day_of_year = (153 * month_index + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The proleptic Gregorian date of days since 1970-01-01, by Howard
/// Hinnant's `civil_from_days`.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

fn digits(text: &str) -> Option<i64> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for Timestamp {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Timestamp".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A time: Unix milliseconds in JSON, and a tag 1 time in CBOR.",
            "type": "integer",
            "format": "int64",
        })
    }
}

/// The schema of a time the Workflow SDK keeps as a number: Unix
/// milliseconds in every format.
#[cfg(feature = "schema")]
pub struct UnixMillis;

#[cfg(feature = "schema")]
impl schemars::JsonSchema for UnixMillis {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "UnixMillis".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A time in Unix milliseconds, an integer in every format.",
            "type": "integer",
            "format": "int64",
        })
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for Millis {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Millis".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A span of milliseconds.",
            "type": "integer",
            "format": "uint64",
            "minimum": 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_times_as_javascript_does() {
        assert_eq!(Timestamp(0).to_iso_string(), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            Timestamp(1_742_984_105_076).to_iso_string(),
            "2025-03-26T10:15:05.076Z"
        );
        assert_eq!(
            Timestamp(951_782_400_000).to_iso_string(),
            "2000-02-29T00:00:00.000Z"
        );
        assert_eq!(Timestamp(-1).to_iso_string(), "1969-12-31T23:59:59.999Z");
        assert_eq!(
            Timestamp(253_402_300_800_000).to_iso_string(),
            "+010000-01-01T00:00:00.000Z"
        );
    }

    #[test]
    fn parses_rfc_3339() {
        for (text, millis) in [
            ("2025-03-26T10:15:05.076Z", 1_742_984_105_076),
            ("2025-03-26T10:15:05.076123456Z", 1_742_984_105_076),
            ("2025-03-26T10:15:05Z", 1_742_984_105_000),
            ("2025-03-26T12:15:05.076+02:00", 1_742_984_105_076),
        ] {
            assert_eq!(Timestamp::parse_rfc3339(text), Some(Timestamp(millis)));
        }
        assert_eq!(Timestamp::parse_rfc3339("yesterday"), None);
    }
}
