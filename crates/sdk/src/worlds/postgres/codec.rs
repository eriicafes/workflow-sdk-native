//! The CBOR columns world-postgres stores.
//!
//! Payloads and other structured columns are CBOR as `cbor-x` writes it,
//! as world-postgres's `Cbor` columns hold it: a payload is a `Uint8Array`
//! (tag 64 over its bytes), a time is a `Date` (tag 1), and an event's data
//! is the SDK's `eventData`.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ciborium::value::Value;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value as Json;
use workflow_sdk_rs_protocol::payload::Payload;

use crate::wire::cbor_x;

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

/// Reads a protocol value from its JSON.
pub(super) fn from_json<T: DeserializeOwned>(value: Json, what: &str) -> Result<T, String> {
    serde_json::from_value(value).map_err(|error| format!("a stored {what}: {error}"))
}
