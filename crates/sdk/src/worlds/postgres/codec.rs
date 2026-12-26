//! The columns world-postgres stores, and the SQL text that writes and
//! reads them.
//!
//! Payloads and other structured columns are CBOR as `cbor-x` writes it,
//! as world-postgres's `Cbor` columns hold it: a payload is a `Uint8Array`
//! (tag 64 over its bytes), a time is a `Date` (tag 1), and an event's data
//! is the SDK's `eventData`. Reads answer rows as `jsonb` objects in the
//! protocol's JSON, with times as Unix milliseconds and each CBOR column as
//! base64, which [`cbor_field`] and [`payload_field`] turn into the
//! protocol's values.
//!
//! Statements are written as SQL text with each value a literal, so a
//! decision's reads, and its writes, go to the server as one simple-query
//! round. Text is quoted with `standard_conforming_strings`, which every
//! transaction sets, and bytes are written in hex.

use std::fmt::Write as _;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ciborium::value::Value;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value as Json;
use workflow_sdk_rs_protocol::payload::Payload;

use crate::wire::cbor_x;

/// SQL text under construction, with values written as literals. SQL
/// text it appends names the World's schema as `workflow.`, which it
/// rewrites to the schema it was made for; literals are written as they
/// are.
pub(super) struct Sql(String, Option<String>);

impl Sql {
    /// Empty SQL text for the World's schema `schema`.
    pub(super) fn new(schema: &str) -> Self {
        Sql(
            String::new(),
            (schema != "workflow").then(|| format!("{}.", super::schema::ident(schema))),
        )
    }

    /// Appends SQL text, naming the World's schema.
    pub(super) fn push(&mut self, sql: &str) -> &mut Self {
        match &self.1 {
            Some(schema) => self.0.push_str(&sql.replace("workflow.", schema)),
            None => self.0.push_str(sql),
        }
        self
    }

    /// Appends SQL text that is already written for the schema.
    pub(super) fn push_raw(&mut self, sql: &str) -> &mut Self {
        self.0.push_str(sql);
        self
    }

    /// Appends a text literal.
    pub(super) fn text(&mut self, value: &str) -> &mut Self {
        self.0.push_str(&literal(value));
        self
    }

    /// Appends a text literal, or `NULL`.
    pub(super) fn opt_text(&mut self, value: Option<&str>) -> &mut Self {
        match value {
            Some(value) => self.text(value),
            None => self.push("NULL"),
        }
    }

    /// Appends a text literal, or `NULL` for an empty string.
    pub(super) fn text_or_null(&mut self, value: &str) -> &mut Self {
        self.opt_text(Some(value).filter(|value| !value.is_empty()))
    }

    /// Appends an integer.
    pub(super) fn int(&mut self, value: impl Into<i128>) -> &mut Self {
        let _ = write!(self.0, "{}", value.into());
        self
    }

    /// Appends an integer, or `NULL`.
    pub(super) fn opt_int(&mut self, value: Option<impl Into<i128>>) -> &mut Self {
        match value {
            Some(value) => self.int(value),
            None => self.push("NULL"),
        }
    }

    /// Appends a boolean.
    pub(super) fn bool(&mut self, value: bool) -> &mut Self {
        self.push(if value { "true" } else { "false" })
    }

    /// Appends a `bytea` literal.
    pub(super) fn bytes(&mut self, value: &[u8]) -> &mut Self {
        self.0.reserve(value.len() * 2 + 12);
        self.0.push_str("'\\x");
        for byte in value {
            let _ = write!(self.0, "{byte:02x}");
        }
        self.0.push_str("'::bytea");
        self
    }

    /// Appends a `bytea` literal, or `NULL`.
    pub(super) fn opt_bytes(&mut self, value: Option<&[u8]>) -> &mut Self {
        match value {
            Some(value) => self.bytes(value),
            None => self.push("NULL"),
        }
    }

    /// Appends a time, given in Unix milliseconds, as a `timestamptz`.
    pub(super) fn time(&mut self, millis: i64) -> &mut Self {
        let _ = write!(
            self.0,
            "(TIMESTAMPTZ 'epoch' + ({millis})::int8 * INTERVAL '1 millisecond')"
        );
        self
    }

    /// Appends a time, or `NULL`.
    pub(super) fn opt_time(&mut self, millis: Option<i64>) -> &mut Self {
        match millis {
            Some(millis) => self.time(millis),
            None => self.push("NULL"),
        }
    }

    /// Appends a `jsonb` literal.
    pub(super) fn json(&mut self, value: &Json) -> &mut Self {
        self.text(&value.to_string()).push("::jsonb")
    }

    /// Appends a text array literal.
    pub(super) fn text_array(&mut self, values: &[&str]) -> &mut Self {
        self.push("ARRAY[");
        for (index, value) in values.iter().enumerate() {
            if index > 0 {
                self.push(", ");
            }
            self.text(value);
        }
        self.push("]::text[]")
    }

    /// The SQL text.
    pub(super) fn into_string(self) -> String {
        self.0
    }

    /// The SQL text so far.
    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

/// A text literal under `standard_conforming_strings`: quotes doubled.
pub(super) fn literal(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for ch in value.chars() {
        match ch {
            '\'' => out.push_str("''"),
            // Text can't hold NUL; the database would refuse it anyway.
            '\0' => out.push('\u{FFFD}'),
            ch => out.push(ch),
        }
    }
    out.push('\'');
    out
}

/// The SQL of a `timestamptz` column read as Unix milliseconds.
pub(super) fn millis(column: &str) -> String {
    format!("(round(extract(epoch FROM {column}) * 1000))::int8")
}

/// The SQL of a `bytea` column read as base64 text.
pub(super) fn base64(column: &str) -> String {
    format!("encode({column}, 'base64')")
}

/// Encodes a value as `cbor-x` does.
pub(super) fn encode(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    cbor_x::encode(value, &mut out);
    out
}

/// A payload as world-postgres's `Cbor` column holds it: a `Uint8Array`.
pub(super) fn payload(payload: &Payload) -> Vec<u8> {
    encode(&Value::Tag(
        64,
        Box::new(Value::Bytes(payload.as_bytes().to_vec())),
    ))
}

/// A payload column's value, or `None`.
pub(super) fn opt_payload(payload: Option<&Payload>) -> Option<Vec<u8>> {
    payload.map(self::payload)
}

/// A protocol value as `cbor-x` writes the SDK's: byte strings as
/// `Uint8Array`s and the protocol's times as `Date`s.
pub(super) fn to_cbor_x<T: Serialize + ?Sized>(value: &T) -> Vec<u8> {
    encode(&sdk_value(
        Value::serialized(value).unwrap_or(Value::Null),
        None,
    ))
}

/// A serialized protocol value as the SDK holds it.
pub(super) fn sdk_value(value: Value, key: Option<&str>) -> Value {
    match value {
        Value::Bytes(bytes) => Value::Tag(64, Box::new(Value::Bytes(bytes))),
        Value::Integer(millis) if key.is_some_and(cbor_x::is_time_key) => {
            cbor_x::date(i128::from(millis) as i64)
        }
        Value::Array(items) => {
            Value::Array(items.into_iter().map(|v| sdk_value(v, None)).collect())
        }
        Value::Map(entries) => Value::Map(
            entries
                .into_iter()
                .filter(|(_, item)| !item.is_null())
                .map(|(name, item)| {
                    let key = name.as_text().map(str::to_owned);
                    (name, sdk_value(item, key.as_deref()))
                })
                .collect(),
        ),
        other => other,
    }
}

/// Reads a `cbor-x` column as the protocol's JSON: times as milliseconds
/// and byte strings as base64.
pub(super) fn cbor_json(bytes: &[u8]) -> Result<Json, String> {
    Ok(to_json(cbor_x::normalize(cbor_x::decode(bytes)?)))
}

/// A payload column's bytes.
pub(super) fn payload_bytes(bytes: &[u8]) -> Result<Vec<u8>, String> {
    match cbor_x::decode(bytes)? {
        Value::Bytes(bytes) => Ok(bytes),
        Value::Tag(_, inner) => match *inner {
            Value::Bytes(bytes) => Ok(bytes),
            _ => Err("a payload column holds no bytes".into()),
        },
        _ => Err("a payload column holds no bytes".into()),
    }
}

/// A CBOR value as JSON, byte strings as base64.
fn to_json(value: Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Bool(b) => Json::Bool(b),
        Value::Integer(n) => {
            let n = i128::from(n);
            match i64::try_from(n) {
                Ok(n) => Json::from(n),
                Err(_) => Json::from(n as f64),
            }
        }
        Value::Float(f) => serde_json::Number::from_f64(f).map_or(Json::Null, Json::Number),
        Value::Text(text) => Json::String(text),
        Value::Bytes(bytes) => Json::String(STANDARD.encode(bytes)),
        Value::Array(items) => Json::Array(items.into_iter().map(to_json).collect()),
        Value::Map(entries) => Json::Object(
            entries
                .into_iter()
                .filter_map(|(key, item)| match key {
                    Value::Text(key) => Some((key, to_json(item))),
                    _ => None,
                })
                .collect(),
        ),
        Value::Tag(_, inner) => to_json(*inner),
        _ => Json::Null,
    }
}

/// Replaces the base64 CBOR at `field` of a row's object with the value it
/// holds, as the protocol's JSON, or removes it when it is null.
pub(super) fn cbor_field(row: &mut Json, field: &str) -> Result<(), String> {
    let Some(object) = row.as_object_mut() else {
        return Ok(());
    };
    match object.remove(field) {
        Some(Json::String(text)) => {
            let bytes = decode_base64(&text)?;
            let value = cbor_json(&bytes)?;
            if !value.is_null() {
                object.insert(field.to_owned(), value);
            }
        }
        Some(Json::Null) | None => {}
        Some(other) => {
            object.insert(field.to_owned(), other);
        }
    }
    Ok(())
}

/// Replaces the base64 CBOR payload at `field` of a row's object with the
/// payload's bytes as base64, or removes it when it is null.
pub(super) fn payload_field(row: &mut Json, field: &str) -> Result<(), String> {
    let Some(object) = row.as_object_mut() else {
        return Ok(());
    };
    match object.remove(field) {
        Some(Json::String(text)) => {
            let bytes = payload_bytes(&decode_base64(&text)?)?;
            object.insert(field.to_owned(), Json::String(STANDARD.encode(bytes)));
        }
        Some(Json::Null) | None => {}
        Some(other) => {
            object.insert(field.to_owned(), other);
        }
    }
    Ok(())
}

/// Decodes base64 text `encode(…, 'base64')` wrote, which breaks lines.
pub(super) fn decode_base64(text: &str) -> Result<Vec<u8>, String> {
    let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    STANDARD
        .decode(compact)
        .map_err(|error| format!("a stored column is not base64: {error}"))
}

/// Reads a protocol value from its JSON.
pub(super) fn from_json<T: DeserializeOwned>(value: Json, what: &str) -> Result<T, String> {
    serde_json::from_value(value).map_err(|error| format!("a stored {what}: {error}"))
}
