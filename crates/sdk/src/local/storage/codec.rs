//! The documents world-local stores in SQLite, as its `db/codec.ts` writes
//! them: an entity or event as the Workflow SDK's World types hold it, as
//! JSON, with each `Date` tagged `{"__type":"Date","value":"<ISO 8601>"}`
//! and each `Uint8Array` tagged `{"__type":"Uint8Array","data":"<base64>"}`.
//!
//! The protocol's JSON differs from the SDK's types only in those values,
//! which it holds as milliseconds and base64 text, in an event's data, which
//! the SDK names `eventData`. Which fields hold times and payloads is read
//! from their names, which the protocol's schema pins.

use serde_json::{Map, Value};

/// The fields of entities and events that hold a time.
pub const TIME_FIELDS: &[&str] = &[
    "acquireAt",
    "completedAt",
    "createdAt",
    "expiredAt",
    "expiresAt",
    "heldAt",
    "leaseExpiresAt",
    "occurredAt",
    "resumeAt",
    "retryAfter",
    "retryAt",
    "startedAt",
    "tokenRetentionUntil",
    "updatedAt",
];

/// The fields of entities and events that hold a payload.
pub const PAYLOAD_FIELDS: &[&str] = &["input", "output", "error", "metadata", "payload", "result"];

/// Writes a run, step, hook or wait, given as the protocol's JSON, as
/// world-local's document.
pub fn encode_entity(mut value: Value) -> String {
    tag(&mut value);
    value.to_string()
}

/// Writes an event, given as the protocol's JSON, as world-local's
/// document.
pub fn encode_event(mut value: Value) -> String {
    if let Value::Object(fields) = &mut value
        && let Some(data) = fields.remove("data")
    {
        fields.insert("eventData".into(), data);
    }
    tag(&mut value);
    value.to_string()
}

/// Reads a document as the protocol's JSON: an event's `eventData` becomes
/// its `data`.
pub fn decode(doc: &str) -> Result<Value, serde_json::Error> {
    let mut value: Value = serde_json::from_str(doc)?;
    untag(&mut value);
    if let Value::Object(fields) = &mut value
        && let Some(data) = fields.remove("eventData")
    {
        fields.insert("data".into(), data);
    }
    Ok(value)
}

/// Formats milliseconds since the epoch as JavaScript's `toISOString` does.
pub fn iso(millis: i64) -> String {
    let days = millis.div_euclid(86_400_000);
    let rest = millis.rem_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    let year = if (0..=9999).contains(&year) {
        format!("{year:04}")
    } else if year < 0 {
        format!("-{:06}", -year)
    } else {
        format!("+{year:06}")
    };
    format!(
        "{year}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rest / 3_600_000,
        rest / 60_000 % 60,
        rest / 1000 % 60,
        rest % 1000
    )
}

/// Reads a time [`iso`] writes, or `Date.parse`'s other UTC forms without
/// fractions past milliseconds.
pub fn parse_iso(text: &str) -> Option<i64> {
    let text = text.strip_suffix('Z')?;
    let (date, time) = text.split_once('T')?;
    let (sign, date) = match date.as_bytes().first()? {
        b'+' => (1, &date[1..]),
        b'-' => (-1, &date[1..]),
        _ => (1, date),
    };
    let mut parts = date.splitn(3, '-');
    let year: i64 = sign * parts.next()?.parse::<i64>().ok()?;
    let month: u32 = parts.next()?.parse().ok()?;
    let day: u32 = parts.next()?.parse().ok()?;
    let (clock, fraction) = time.split_once('.').unwrap_or((time, "0"));
    let mut clock = clock.splitn(3, ':');
    let hours: i64 = clock.next()?.parse().ok()?;
    let minutes: i64 = clock.next()?.parse().ok()?;
    let seconds: i64 = clock.next().unwrap_or("0").parse().ok()?;
    let millis: i64 = format!("{fraction:0<3}").get(..3)?.parse().ok()?;
    let days = days_from_civil(year, month, day);
    Some(days * 86_400_000 + hours * 3_600_000 + minutes * 60_000 + seconds * 1000 + millis)
}

fn tag(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            for (key, item) in fields.iter_mut() {
                if TIME_FIELDS.contains(&key.as_str())
                    && let Some(millis) = item.as_i64()
                {
                    *item = tagged("Date", "value", iso(millis));
                } else if PAYLOAD_FIELDS.contains(&key.as_str())
                    && let Value::String(data) = item
                {
                    let data = std::mem::take(data);
                    *item = tagged("Uint8Array", "data", data);
                } else {
                    tag(item);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(tag),
        _ => {}
    }
}

fn untag(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            let kind = fields.get("__type").and_then(Value::as_str);
            match kind {
                Some("Date") => {
                    if let Some(millis) = fields
                        .get("value")
                        .and_then(Value::as_str)
                        .and_then(parse_iso)
                    {
                        *value = Value::from(millis);
                    }
                }
                Some("Uint8Array") => {
                    if let Some(Value::String(data)) = fields.get_mut("data") {
                        *value = Value::String(std::mem::take(data));
                    }
                }
                _ => fields.values_mut().for_each(untag),
            }
        }
        Value::Array(items) => items.iter_mut().for_each(untag),
        _ => {}
    }
}

fn tagged(kind: &str, key: &str, text: String) -> Value {
    let mut fields = Map::new();
    fields.insert("__type".into(), Value::from(kind));
    fields.insert(key.into(), Value::String(text));
    Value::Object(fields)
}

// Howard Hinnant's days_from_civil and civil_from_days.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month = i64::from(month);
    let day_of_year =
        (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_index + 2) / 5 + 1) as u32;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    } as u32;
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_format_as_javascript_does() {
        assert_eq!(iso(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso(1_742_984_105_076), "2025-03-26T10:15:05.076Z");
        assert_eq!(iso(-1), "1969-12-31T23:59:59.999Z");
        assert_eq!(iso(951_782_400_000), "2000-02-29T00:00:00.000Z");
        for millis in [
            0,
            1_742_984_105_076,
            -1,
            951_782_400_000,
            253_402_300_799_999,
        ] {
            assert_eq!(parse_iso(&iso(millis)), Some(millis));
        }
    }

    #[test]
    fn documents_tag_times_and_payloads() {
        let event = serde_json::json!({
            "runId": "wrun_1",
            "eventId": "evnt_00000000000000000000000001",
            "eventType": "run_created",
            "data": { "workflowName": "w", "input": "AAE=" },
            "createdAt": 0,
            "specVersion": 9,
        });
        let doc = encode_event(event.clone());
        let stored: Value = serde_json::from_str(&doc).unwrap();
        assert_eq!(
            stored["eventData"]["input"],
            serde_json::json!({ "__type": "Uint8Array", "data": "AAE=" })
        );
        assert_eq!(
            stored["createdAt"],
            serde_json::json!({ "__type": "Date", "value": "1970-01-01T00:00:00.000Z" })
        );
        assert_eq!(decode(&doc).unwrap(), event);
    }

    /// The fields the codec tags are exactly the protocol's times and
    /// payloads in the entities and events world-local stores.
    #[test]
    fn tagged_fields_match_the_schema() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../spec/schema/protocol.json"
        );
        let schema: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let defs = schema["$defs"].as_object().unwrap();
        let stored = |name: &str| {
            [
                "Run",
                "Step",
                "Hook",
                "Wait",
                "Event",
                "HookResumeContext",
                "HookForceClaim",
            ]
            .contains(&name)
                || name.ends_with("Data")
        };
        let mut checked = 0;
        for (name, def) in defs.iter().filter(|(name, _)| stored(name)) {
            let Some(properties) = def["properties"].as_object() else {
                continue;
            };
            for (field, shape) in properties {
                let text = shape.to_string();
                let time = text.contains("\"#/$defs/Timestamp\"");
                let payload = text.contains("\"#/$defs/Payload\"");
                assert_eq!(
                    time,
                    TIME_FIELDS.contains(&field.as_str()) && !payload,
                    "{name}.{field}: {text}"
                );
                if PAYLOAD_FIELDS.contains(&field.as_str()) || payload {
                    assert!(payload, "{name}.{field} is no payload: {text}");
                }
                checked += 1;
            }
        }
        assert!(checked > 50);
    }
}
