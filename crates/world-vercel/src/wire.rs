//! The Vercel World's wire: CBOR as `cbor-x` writes it, the event frames of
//! the `/v4` and `/v5` events routes, and the conversion of the World's
//! values to the protocol's.

use ciborium::value::Value;

use crate::time::parse_iso;

/// The content type of a stream of event frames.
pub(crate) const FRAMES_CONTENT_TYPE: &str = "application/vnd.workflow.v4-frames";

/// CBOR's date tag: seconds since the Unix epoch.
const TAG_DATE: u64 = 1;

/// A value of a frame's meta map, in the order its keys are written.
pub(crate) type Map = Vec<(String, Value)>;

/// Encodes a value as `cbor-x` does: every map with a 16-bit length,
/// integers past 32 bits as 64-bit floats, and integral floats as integers.
pub(crate) fn encode(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Integer(n) => integer(i128::from(*n), out),
        Value::Float(f) => float(*f, out),
        Value::Bytes(bytes) => {
            head(2, bytes.len() as u64, out);
            out.extend_from_slice(bytes);
        }
        Value::Text(text) => {
            head(3, text.len() as u64, out);
            out.extend_from_slice(text.as_bytes());
        }
        Value::Array(items) => {
            head(4, items.len() as u64, out);
            for item in items {
                encode(item, out);
            }
        }
        Value::Map(entries) => {
            map_head(entries.len(), out);
            for (key, item) in entries {
                encode(key, out);
                encode(item, out);
            }
        }
        Value::Tag(tag, inner) => {
            head(6, *tag, out);
            match (*tag, inner.as_ref()) {
                // cbor-x writes a date's whole seconds with a 32-bit head.
                (TAG_DATE, Value::Integer(seconds)) => {
                    out.push(0x1a);
                    out.extend_from_slice(
                        &(u64::try_from(*seconds).unwrap_or_default() as u32).to_be_bytes(),
                    );
                }
                _ => encode(inner, out),
            }
        }
        Value::Bool(false) => out.push(0xf4),
        Value::Bool(true) => out.push(0xf5),
        Value::Null => out.push(0xf6),
        _ => out.push(0xf7),
    }
}

/// Encodes a meta map, keys in order.
pub(crate) fn encode_map(entries: &Map, out: &mut Vec<u8>) {
    map_head(entries.len(), out);
    for (key, item) in entries {
        encode(&Value::Text(key.clone()), out);
        encode(item, out);
    }
}

/// A time as `cbor-x` writes a `Date`: tag 1 over whole seconds as a 32-bit
/// integer when they fit, else over fractional seconds as a float.
pub(crate) fn date(millis: i64) -> Value {
    let seconds = if millis % 1000 == 0 && (0..1 << 32).contains(&(millis / 1000)) {
        Value::Integer((millis / 1000).into())
    } else {
        Value::Float(millis as f64 / 1000.0)
    };
    Value::Tag(TAG_DATE, Box::new(seconds))
}

/// Encodes one frame: its meta's length, the meta, the body's length and
/// the body.
pub(crate) fn frame(meta: &Map, body: &[u8], out: &mut Vec<u8>) {
    let mut encoded = Vec::new();
    encode_map(meta, &mut encoded);
    out.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
    out.extend_from_slice(&encoded);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(body);
}

/// A decoded frame.
pub(crate) struct Frame {
    /// The meta map.
    pub(crate) meta: Value,
    /// The raw body.
    pub(crate) body: Vec<u8>,
}

/// How a frame stream ended.
pub(crate) enum Frames {
    /// Every frame, ending at a frame boundary.
    Whole(Vec<Frame>),
    /// The frames before a frame the stream cut off.
    Cut(Vec<Frame>),
}

/// Splits a body into frames. A meta that is not CBOR fails.
pub(crate) fn frames(mut body: &[u8]) -> Result<Frames, String> {
    let mut out = Vec::new();
    while !body.is_empty() {
        let Some((meta, rest)) = chunk(body) else {
            return Ok(Frames::Cut(out));
        };
        let Some((payload, rest)) = chunk(rest) else {
            return Ok(Frames::Cut(out));
        };
        let meta = decode(meta)?;
        if !matches!(meta, Value::Map(_)) {
            return Err("frame meta is not a map".into());
        }
        out.push(Frame {
            meta,
            body: payload.to_vec(),
        });
        body = rest;
    }
    Ok(Frames::Whole(out))
}

/// Decodes one CBOR value.
pub(crate) fn decode(bytes: &[u8]) -> Result<Value, String> {
    ciborium::de::from_reader(bytes).map_err(|error| error.to_string())
}

/// Converts a value the World sent to the protocol's form: dates, tagged or
/// as ISO strings under a time key, to Unix milliseconds, `eventData` to
/// `data`, and payloads that are not bytes, such as lazy refs, and nulls
/// dropped.
pub(crate) fn normalize(value: Value) -> Value {
    normalize_at(value, None)
}

fn normalize_at(value: Value, key: Option<&str>) -> Value {
    match value {
        Value::Tag(TAG_DATE, inner) => match *inner {
            Value::Integer(seconds) => Value::Integer(
                i64::try_from(i128::from(seconds) * 1000)
                    .unwrap_or_default()
                    .into(),
            ),
            Value::Float(seconds) => Value::Integer(((seconds * 1000.0).round() as i64).into()),
            other => other,
        },
        Value::Tag(_, inner) => normalize_at(*inner, key),
        Value::Text(text) if key.is_some_and(is_time_key) => match parse_iso(&text) {
            Some(millis) => Value::Integer(millis.into()),
            None => Value::Text(text),
        },
        Value::Float(f) if key.is_some_and(is_time_key) => {
            Value::Integer((f.round() as i64).into())
        }
        Value::Array(items) => Value::Array(items.into_iter().map(normalize).collect()),
        Value::Map(entries) => Value::Map(
            entries
                .into_iter()
                .filter_map(|(name, item)| {
                    let text = name.as_text().map(str::to_owned);
                    if matches!(item, Value::Null) {
                        return None;
                    }
                    if let Some(text) = &text
                        && PAYLOAD_KEYS.contains(&text.as_str())
                        && !matches!(item, Value::Bytes(_) | Value::Tag(..))
                    {
                        return None;
                    }
                    let item = normalize_at(item, text.as_deref());
                    let name = match text.as_deref() {
                        Some("eventData") => Value::Text("data".into()),
                        _ => name,
                    };
                    Some((name, item))
                })
                .collect(),
        ),
        other => other,
    }
}

/// Reads a field of a map.
pub(crate) fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value
        .as_map()?
        .iter()
        .find(|(key, _)| key.as_text() == Some(name))
        .map(|(_, item)| item)
}

/// Sets a field of a map, replacing it when present.
pub(crate) fn set_field(value: &mut Value, name: &str, item: Value) {
    if let Value::Map(entries) = value {
        match entries
            .iter_mut()
            .find(|(key, _)| key.as_text() == Some(name))
        {
            Some(entry) => entry.1 = item,
            None => entries.push((Value::Text(name.into()), item)),
        }
    }
}

/// Removes a field of a map.
pub(crate) fn take_field(value: &mut Value, name: &str) -> Option<Value> {
    let entries = value.as_map_mut()?;
    let index = entries
        .iter()
        .position(|(key, _)| key.as_text() == Some(name))?;
    Some(entries.remove(index).1)
}

/// Reads a non-negative integer.
pub(crate) fn uint(value: Option<&Value>) -> Option<u64> {
    match value? {
        Value::Integer(n) => u64::try_from(*n).ok(),
        Value::Float(f) if f.fract() == 0.0 && *f >= 0.0 && *f <= 9_007_199_254_740_992.0 => {
            Some(*f as u64)
        }
        _ => None,
    }
}

/// Converts a JSON value to CBOR.
pub(crate) fn from_json(value: serde_json::Value) -> Value {
    match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => Value::Integer(i.into()),
            (_, Some(u)) => Value::Integer(u.into()),
            _ => Value::Float(n.as_f64().unwrap_or_default()),
        },
        serde_json::Value::String(s) => Value::Text(s),
        serde_json::Value::Array(items) => Value::Array(items.into_iter().map(from_json).collect()),
        serde_json::Value::Object(entries) => Value::Map(
            entries
                .into_iter()
                .map(|(key, item)| (Value::Text(key), from_json(item)))
                .collect(),
        ),
    }
}

/// The fields that hold payload bytes.
const PAYLOAD_KEYS: [&str; 7] = [
    "input",
    "output",
    "error",
    "result",
    "payload",
    "metadata",
    "dynamicWorkflowCode",
];

/// The fields the protocol holds times in.
fn is_time_key(key: &str) -> bool {
    matches!(
        key,
        "acquireAt"
            | "at"
            | "completedAt"
            | "createdAt"
            | "expiredAt"
            | "expiresAt"
            | "heldAt"
            | "leaseExpiresAt"
            | "occurredAt"
            | "resumeAt"
            | "retryAfter"
            | "retryAt"
            | "startedAt"
            | "stepCreatedAt"
            | "tokenRetentionUntil"
            | "updatedAt"
            | "disposedAt"
            | "runCreatedAt"
            | "receivedAt"
            | "firstSeenAt"
            | "lastSeenAt"
            | "currentWindowStart"
            | "maxWindowStart"
    )
}

fn chunk(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let length = u32::from_be_bytes(bytes.get(..4)?.try_into().ok()?) as usize;
    let rest = &bytes[4..];
    (rest.len() >= length).then(|| rest.split_at(length))
}

fn integer(n: i128, out: &mut Vec<u8>) {
    const LIMIT: i128 = 1 << 32;
    if (0..LIMIT).contains(&n) {
        head(0, n as u64, out);
    } else if (-LIMIT..0).contains(&n) {
        head(1, (-1 - n) as u64, out);
    } else {
        out.push(0xfb);
        out.extend_from_slice(&(n as f64).to_be_bytes());
    }
}

fn float(f: f64, out: &mut Vec<u8>) {
    if f.fract() == 0.0 && f.abs() < 4_294_967_296.0 {
        integer(f as i128, out);
    } else {
        out.push(0xfb);
        out.extend_from_slice(&f.to_be_bytes());
    }
}

fn map_head(length: usize, out: &mut Vec<u8>) {
    if length < 1 << 16 {
        out.push(0xb9);
        out.extend_from_slice(&(length as u16).to_be_bytes());
    } else {
        out.push(0xba);
        out.extend_from_slice(&(length as u32).to_be_bytes());
    }
}

fn head(major: u8, n: u64, out: &mut Vec<u8>) {
    let major = major << 5;
    match n {
        0..=23 => out.push(major | n as u8),
        24..=0xff => out.extend_from_slice(&[major | 24, n as u8]),
        0x100..=0xffff => {
            out.push(major | 25);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        }
        0x1_0000..=0xffff_ffff => {
            out.push(major | 26);
            out.extend_from_slice(&(n as u32).to_be_bytes());
        }
        _ => {
            out.push(major | 27);
            out.extend_from_slice(&n.to_be_bytes());
        }
    }
}
