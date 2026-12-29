//! The RPC's encoding: CBOR values with lower camel case keys, tagged times,
//! durations in nanoseconds, and event data as bytes holding its own CBOR.
//!
//! Rust values are serialized with serde to CBOR values, then converted at
//! the keys the protocol holds times, durations and event data in. Reading
//! converts them back and drops nulls, so a missing key and a null both read
//! as the field's default.
//!
//! The server and the client each use part of it.
#![cfg_attr(not(all(feature = "server", feature = "remote")), allow(dead_code))]

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ciborium::value::{Integer, Value};
use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_sdk_rs_core::protocol::ids::{HookId, RunId};
use workflow_sdk_rs_core::protocol::time::Millis;
use workflow_sdk_rs_core::protocol::world::{WorldError, WorldErrorCode};

use crate::worlds::world_error;

pub(crate) mod cbor_x;
pub(crate) mod delivery;

#[cfg(all(test, feature = "server", feature = "remote"))]
mod tests;

/// The RPC's media type.
pub(crate) const CONTENT_TYPE: &str = "application/cbor";

/// The RPC version this crate speaks.
pub(crate) const RPC_VERSION: u64 = 1;

const TAG_TIME: u64 = 0;
const TAG_EPOCH: u64 = 1;
const NANOS_PER_MILLI: i128 = 1_000_000;

/// Encodes a value as CBOR.
pub(crate) fn encode(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(value, &mut out).expect("a CBOR value encodes");
    out
}

/// Decodes CBOR.
pub(crate) fn decode(bytes: &[u8]) -> Result<Value, String> {
    ciborium::from_reader(bytes).map_err(|error| format!("the body is not CBOR: {error}"))
}

/// Returns a Rust value as the protocol writes it.
pub(crate) fn to_wire<T: Serialize + ?Sized>(value: &T) -> Value {
    let value = Value::serialized(value).expect("protocol values serialize");
    outgoing(value, None)
}

/// Reads a Rust value from the protocol's form.
pub(crate) fn from_wire<T: DeserializeOwned>(value: Value) -> Result<T, String> {
    incoming(value, None)
        .deserialized()
        .map_err(|error| error.to_string())
}

/// Returns a value with the protocol's times, durations and event data
/// converted to Rust's: times and durations to milliseconds, and event data
/// decoded.
pub(crate) fn incoming(value: Value, key: Option<&str>) -> Value {
    match value {
        Value::Tag(TAG_TIME, inner) => match *inner {
            Value::Text(text) => parse_iso(&text).map_or(Value::Text(text), int),
            other => incoming(other, key),
        },
        Value::Tag(TAG_EPOCH, inner) => match *inner {
            Value::Integer(seconds) => int((i128::from(seconds) * 1000) as i64),
            Value::Float(seconds) => int((seconds * 1000.0).round() as i64),
            other => other,
        },
        Value::Tag(_, inner) => incoming(*inner, key),
        Value::Text(text) if key.is_some_and(is_time_key) => {
            parse_iso(&text).map_or(Value::Text(text), int)
        }
        Value::Integer(nanos) if key.is_some_and(is_duration_key) => {
            let nanos = i128::from(nanos);
            int(((nanos + NANOS_PER_MILLI - 1).div_euclid(NANOS_PER_MILLI)) as i64)
        }
        // The SDK's CBOR encoders write a whole number as an integer.
        Value::Integer(number) if key.is_some_and(is_float_key) => {
            Value::Float(i128::from(number) as f64)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(|v| incoming(v, None)).collect()),
        Value::Map(entries) => {
            let event = entries
                .iter()
                .any(|(name, _)| name.as_text() == Some("eventType"));
            Value::Map(
                entries
                    .into_iter()
                    .filter_map(|(name, item)| {
                        let text = name.as_text().map(str::to_owned);
                        let item = match (text.as_deref(), item) {
                            (_, Value::Null) => return None,
                            (Some("data"), Value::Bytes(bytes)) if event => event_data_in(&bytes)?,
                            (Some(key), item) if DATA_KEYS.contains(&key) => plain(item),
                            (key, item) => incoming(item, key),
                        };
                        Some((name, item))
                    })
                    .collect(),
            )
        }
        other => other,
    }
}

/// Returns a value with Rust's times, durations and event data converted to
/// the protocol's.
fn outgoing(value: Value, key: Option<&str>) -> Value {
    match value {
        Value::Integer(millis) if key.is_some_and(is_time_key) => time(i128::from(millis) as i64),
        Value::Integer(millis) if key.is_some_and(is_duration_key) => Value::Integer(
            Integer::try_from(i128::from(millis) * NANOS_PER_MILLI).unwrap_or(millis),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(|v| outgoing(v, None)).collect()),
        Value::Map(entries) => {
            let event = entries
                .iter()
                .any(|(name, _)| name.as_text() == Some("eventType"));
            Value::Map(
                entries
                    .into_iter()
                    .filter_map(|(name, item)| {
                        let text = name.as_text().map(str::to_owned);
                        let item = match (text.as_deref(), item) {
                            (Some("data"), Value::Null) if event => return None,
                            (Some("data"), item) if event => {
                                Value::Bytes(encode(&data_out(item, None)))
                            }
                            (Some(key), item) if DATA_KEYS.contains(&key) => item,
                            (key, item) => outgoing(item, key),
                        };
                        Some((name, item))
                    })
                    .collect(),
            )
        }
        other => other,
    }
}

/// Reads an event's data from its CBOR, or `None` for data that is empty.
/// Data that is not CBOR stays bytes, which no event's data reads from.
fn event_data_in(bytes: &[u8]) -> Option<Value> {
    if bytes.is_empty() {
        return None;
    }
    let Ok(value) = decode(bytes) else {
        return Some(Value::Bytes(bytes.to_vec()));
    };
    match data_in(value, None) {
        Value::Null => None,
        Value::Map(entries) if entries.is_empty() => None,
        value => Some(value),
    }
}

/// Converts event data to Rust's form: times to milliseconds, nulls dropped.
fn data_in(value: Value, key: Option<&str>) -> Value {
    match value {
        Value::Tag(TAG_TIME | TAG_EPOCH, _) => incoming(value, None),
        Value::Tag(_, inner) => data_in(*inner, key),
        Value::Text(text) if key.is_some_and(is_time_key) => {
            parse_iso(&text).map_or(Value::Text(text), int)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(|v| data_in(v, None)).collect()),
        Value::Map(entries) => Value::Map(
            entries
                .into_iter()
                .filter(|(_, item)| !item.is_null())
                .map(|(name, item)| {
                    let item = match name.as_text() {
                        Some(key) if DATA_KEYS.contains(&key) => plain(item),
                        key => data_in(item, key),
                    };
                    (name, item)
                })
                .collect(),
        ),
        other => other,
    }
}

/// Converts event data from Rust's form: times to tag 1 times.
fn data_out(value: Value, key: Option<&str>) -> Value {
    match value {
        Value::Integer(millis) if key.is_some_and(is_time_key) => epoch(i128::from(millis) as i64),
        Value::Array(items) => Value::Array(items.into_iter().map(|v| data_out(v, None)).collect()),
        Value::Map(entries) => Value::Map(
            entries
                .into_iter()
                .map(|(name, item)| {
                    let item = match name.as_text() {
                        Some(key) if DATA_KEYS.contains(&key) => item,
                        key => data_out(item, key),
                    };
                    (name, item)
                })
                .collect(),
        ),
        other => other,
    }
}

/// Returns a time as event data holds it: a tag 1 time of epoch seconds, an
/// integer on a whole second and a float otherwise.
fn epoch(millis: i64) -> Value {
    let seconds = if millis % 1000 == 0 {
        int(millis / 1000)
    } else {
        Value::Float(millis as f64 / 1000.0)
    };
    Value::Tag(TAG_EPOCH, Box::new(seconds))
}

/// Converts a value to JSON: bytes as base64 text and times as RFC 3339
/// text.
pub(crate) fn to_json(value: Value, key: Option<&str>) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => serde_json::Value::Bool(b),
        Value::Integer(n) if key.is_some_and(is_time_key) => {
            serde_json::Value::String(format_iso(i128::from(n) as i64))
        }
        Value::Integer(n) => {
            let n = i128::from(n);
            match (i64::try_from(n), u64::try_from(n)) {
                (Ok(i), _) => i.into(),
                (_, Ok(u)) => u.into(),
                _ => serde_json::Value::from(n as f64),
            }
        }
        Value::Float(f) => serde_json::Value::from(f),
        Value::Text(text) => serde_json::Value::String(text),
        Value::Bytes(bytes) => serde_json::Value::String(STANDARD.encode(bytes)),
        Value::Array(items) => {
            serde_json::Value::Array(items.into_iter().map(|v| to_json(v, None)).collect())
        }
        Value::Map(entries) => serde_json::Value::Object(
            entries
                .into_iter()
                .filter_map(|(name, item)| {
                    let name = name.into_text().ok()?;
                    let item = if DATA_KEYS.contains(&name.as_str()) {
                        to_json(item, None)
                    } else {
                        to_json(item, Some(&name))
                    };
                    Some((name, item))
                })
                .collect(),
        ),
        Value::Tag(_, inner) => to_json(*inner, key),
        _ => serde_json::Value::Null,
    }
}

/// Returns JSON's text.
pub(crate) fn json_text(json: &serde_json::Value) -> Vec<u8> {
    serde_json::to_vec(json).expect("JSON values encode")
}

/// Returns a data map's value with its tags taken off, nulls kept.
fn plain(value: Value) -> Value {
    match value {
        Value::Tag(_, inner) => plain(*inner),
        Value::Array(items) => Value::Array(items.into_iter().map(plain).collect()),
        Value::Map(entries) => Value::Map(
            entries
                .into_iter()
                .map(|(name, item)| (name, plain(item)))
                .collect(),
        ),
        other => other,
    }
}

/// Returns a time as the protocol writes it: a tag 0 RFC 3339 string.
pub(crate) fn time(millis: i64) -> Value {
    Value::Tag(TAG_TIME, Box::new(Value::Text(format_iso(millis))))
}

/// Returns an integer value.
pub(crate) fn int(n: i64) -> Value {
    Value::Integer(n.into())
}

/// Returns a map of text keys.
pub(crate) fn map(entries: Vec<(&str, Value)>) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(name, item)| (Value::Text(name.to_owned()), item))
            .collect(),
    )
}

/// Returns a map's entry.
pub(crate) fn get<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value
        .as_map()?
        .iter()
        .find(|(name, _)| name.as_text() == Some(key))
        .map(|(_, item)| item)
}

/// Removes a map's entry.
pub(crate) fn take(value: &mut Value, key: &str) -> Option<Value> {
    let entries = value.as_map_mut()?;
    let index = entries
        .iter()
        .position(|(name, _)| name.as_text() == Some(key))?;
    Some(entries.remove(index).1)
}

/// Sets a map's entry, making the value a map if it is not one.
pub(crate) fn set(value: &mut Value, key: &str, item: Value) {
    if !value.is_map() {
        *value = Value::Map(Vec::new());
    }
    let entries = value.as_map_mut().expect("a map");
    match entries
        .iter_mut()
        .find(|(name, _)| name.as_text() == Some(key))
    {
        Some((_, existing)) => *existing = item,
        None => entries.push((Value::Text(key.to_owned()), item)),
    }
}

/// Sets a map's entry when it has none.
pub(crate) fn fill(value: &mut Value, key: &str, item: Value) {
    if value.is_map() && get(value, key).is_none() {
        set(value, key, item);
    }
}

/// Returns a map's text entry.
pub(crate) fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    get(value, key)?.as_text()
}

/// Returns a map's integer entry.
pub(crate) fn integer(value: &Value, key: &str) -> Option<i128> {
    match get(value, key)? {
        Value::Integer(n) => Some(i128::from(*n)),
        Value::Float(f) if f.fract() == 0.0 => Some(*f as i128),
        _ => None,
    }
}

/// Returns a map's boolean entry, false when it has none.
pub(crate) fn flag(value: &Value, key: &str) -> bool {
    matches!(get(value, key), Some(Value::Bool(true)))
}

/// Removes entries that hold the zero value of their key's type, for inputs
/// that read an empty value as none: empty text, zero and empty lists.
pub(crate) fn drop_empty(value: &mut Value, keys: &[&str]) {
    if let Some(entries) = value.as_map_mut() {
        entries.retain(|(name, item)| {
            let listed = name.as_text().is_some_and(|name| keys.contains(&name));
            !(listed && is_empty(item))
        });
    }
}

fn is_empty(value: &Value) -> bool {
    match value {
        Value::Text(text) => text.is_empty(),
        Value::Integer(n) => i128::from(*n) == 0,
        Value::Array(items) => items.is_empty(),
        Value::Map(entries) => entries.is_empty(),
        Value::Bytes(bytes) => bytes.is_empty(),
        Value::Null => true,
        _ => false,
    }
}

/// The keys whose maps hold data, which keep their keys and values as they
/// are.
const DATA_KEYS: [&str; 4] = ["attributes", "executionContext", "traceCarrier", "header"];

/// The keys the protocol holds times in.
fn is_time_key(key: &str) -> bool {
    matches!(
        key,
        "acquireAt"
            | "at"
            | "completedAt"
            | "createdAt"
            | "currentWindowStart"
            | "disposedAt"
            | "endTime"
            | "expiredAt"
            | "expiresAt"
            | "firstSeenAt"
            | "heldAt"
            | "hopAt"
            | "lastSeenAt"
            | "leaseExpiresAt"
            | "maxWindowStart"
            | "notBefore"
            | "occurredAt"
            | "receivedAt"
            | "resumeAt"
            | "retryAfter"
            | "retryAt"
            | "runCreatedAt"
            | "startTime"
            | "startedAt"
            | "stepCreatedAt"
            | "tokenRetentionUntil"
            | "updatedAt"
    )
}

/// The keys the protocol holds durations in.
fn is_duration_key(key: &str) -> bool {
    matches!(key, "retention" | "timeout" | "wait")
}

/// Reports whether a field is a number that may have a fraction.
fn is_float_key(key: &str) -> bool {
    matches!(
        key,
        "currentLookbackDays"
            | "delaySeconds"
            | "maxLookbackDays"
            | "retentionSeconds"
            | "timeoutSeconds"
    )
}

// Errors.

/// An RPC failure: the World's error and what the protocol adds to it.
#[derive(Debug)]
pub(crate) struct Failure {
    /// The error, boxed to keep results small.
    pub(crate) error: Box<WorldError>,
    /// The fields of an error that has some.
    pub(crate) details: Option<Value>,
    /// The other errors the failure is, by their RPC sentinels, each with
    /// its fields when it has some.
    pub(crate) also: Vec<(&'static str, Option<Value>)>,
}

impl From<WorldError> for Failure {
    fn from(error: WorldError) -> Self {
        Failure {
            error: Box::new(error),
            details: None,
            also: Vec::new(),
        }
    }
}

/// A request the server could not decode or route.
pub(crate) fn invalid(message: impl Into<String>) -> Failure {
    world_error(
        WorldErrorCode::InvalidArgument,
        format!("invalid RPC request: {}", message.into()),
    )
    .into()
}

/// An error of the sentinel table: its RPC sentinel, code and the Workflow
/// SDK error a client reports.
struct Kind {
    sentinel: &'static str,
    code: &'static str,
    name: Option<&'static str>,
    /// The code the Workflow SDK gives the error.
    sdk_code: Option<&'static str>,
    /// The HTTP status, when it isn't the code's.
    status: Option<u16>,
}

impl Kind {
    /// Returns the kind with its Workflow SDK code and HTTP status.
    const fn sdk(mut self, code: &'static str, status: Option<u16>) -> Kind {
        self.sdk_code = Some(code);
        self.status = status;
        self
    }
}

const fn kind(sentinel: &'static str, code: &'static str, name: Option<&'static str>) -> Kind {
    Kind {
        sentinel,
        code,
        name,
        sdk_code: None,
        status: None,
    }
}

const fn lock_refusal(sentinel: &'static str) -> Kind {
    kind(sentinel, "invalid_argument", None).sdk(sentinel, Some(422))
}

/// The sentinel table, in its order.
const KINDS: [Kind; 40] = [
    kind("start_unconfirmed", "internal", None),
    kind("workflow_not_registered", "not_found", None),
    kind(
        "run_not_found",
        "not_found",
        Some("WorkflowRunNotFoundError"),
    ),
    kind("step_not_found", "not_found", None),
    kind("event_not_found", "not_found", None),
    kind("hook_not_found", "not_found", Some("HookNotFoundError")),
    lock_refusal("lock-request-mismatch"),
    lock_refusal("lock-acquired-without-lock-created"),
    lock_refusal("lock-not-held"),
    lock_refusal("lock-call-unknown"),
    kind("event_invalid", "invalid_argument", None),
    kind("wait_completion_out_of_band", "conflict", None).sdk("wait-completion-in-band-only", None),
    kind("entity_conflict", "conflict", Some("EntityConflictError")),
    kind(
        "run_not_supported",
        "invalid_argument",
        Some("RunNotSupportedError"),
    ),
    kind(
        "attribute_invalid",
        "invalid_argument",
        Some("AttributeValidationError"),
    ),
    kind("too_early", "too_early", Some("TooEarlyError")),
    kind(
        "run_already_exists",
        "conflict",
        Some("EntityConflictError"),
    ),
    kind("run_expired", "conflict", Some("RunExpiredError")).sdk("run-expired", Some(410)),
    kind("step_not_startable", "conflict", None),
    kind("stream_closed", "conflict", None),
    kind("stream_expired", "not_found", Some("StreamExpiredError"))
        .sdk("stream-expired", Some(410)),
    kind("hook_conflict", "conflict", Some("HookConflictError")),
    kind("start_hook_rejected", "invalid_argument", None)
        .sdk("START_HOOK_ADMISSION_REJECTED", None),
    kind("start_hook_disabled", "invalid_argument", None)
        .sdk("START_HOOK_ADMISSION_DISABLED", None),
    kind("hook_not_active", "conflict", None),
    kind(
        "hook_force_claimed",
        "conflict",
        Some("HookForceClaimedError"),
    ),
    kind(
        "in_band_superseded",
        "conflict",
        Some("InBandSupersededError"),
    )
    .sdk("in-band-superseded", Some(412)),
    kind("run_cancelled", "conflict", None),
    kind("resume_not_queued", "internal", None),
    kind("webhook_request_too_large", "invalid_argument", None),
    kind("deployment_unavailable", "internal", None),
    kind("deployment_mismatch", "internal", None),
    kind("corrupted_event_log", "internal", None),
    kind("delete_data_invalid", "invalid_argument", None),
    kind("usage_unavailable", "unimplemented", None).sdk("USAGE_UNAVAILABLE", None),
    kind("usage_read_failed", "internal", None).sdk("USAGE_READ_FAILED", None),
    kind("unsupported", "unimplemented", None),
    kind("throttled", "resource_exhausted", Some("ThrottleError")),
    kind("cancelled", "cancelled", None),
    kind("deadline_exceeded", "deadline_exceeded", None),
];

/// The Rust sentinels whose RPC names differ, as `(rust, rpc)`.
const RENAMED: [(&str, &str); 5] = [
    (
        "wait-completion-in-band-only",
        "wait_completion_out_of_band",
    ),
    ("START_HOOK_ADMISSION_REJECTED", "start_hook_rejected"),
    ("START_HOOK_ADMISSION_DISABLED", "start_hook_disabled"),
    ("DEPLOYMENT_MISMATCH", "deployment_mismatch"),
    ("stream-expired", "stream_expired"),
];

/// The RPC sentinel of a Rust sentinel.
pub(crate) fn rpc_sentinel(sentinel: &str) -> &str {
    RENAMED
        .iter()
        .find(|(rust, _)| *rust == sentinel)
        .map_or(sentinel, |(_, rpc)| rpc)
}

/// The Rust sentinel of an RPC sentinel.
fn rust_sentinel(sentinel: &str) -> &str {
    RENAMED
        .iter()
        .find(|(_, rpc)| *rpc == sentinel)
        .map_or(sentinel, |(rust, _)| rust)
}

/// Returns a failure as the RPC's error. The failure's sentinel and the
/// ones in `also` are put in the table's order, the first named in
/// `sentinel` and the rest in `also`. A sentinel the table lacks is a code
/// of the Workflow SDK's, sent as `sdkCode` alone.
pub(crate) fn rpc_error(failure: &Failure) -> Value {
    let error = &failure.error;
    let mut sentinels: Vec<(&str, Option<Value>)> = Vec::new();
    let mut sdk_code = None;
    if let Some(kind) = kind_of(error) {
        sentinels.push((kind.sentinel, failure.details.clone()));
    } else if !error.sentinel.is_empty() {
        sdk_code = Some(error.sentinel.as_str());
    }
    sentinels.extend(failure.also.iter().cloned());
    let position = |sentinel: &str| {
        KINDS
            .iter()
            .position(|kind| kind.sentinel == sentinel)
            .unwrap_or(KINDS.len())
    };
    sentinels.sort_by_key(|(sentinel, _)| position(sentinel));
    sentinels.dedup_by_key(|(sentinel, _)| *sentinel);
    let first = sentinels
        .first()
        .and_then(|(sentinel, _)| KINDS.iter().find(|kind| kind.sentinel == *sentinel));
    let code = first.map_or(code_name(error.code), |kind| kind.code);
    let sdk_code = first.and_then(|kind| kind.sdk_code).or(sdk_code);
    let mut value = map(vec![
        ("code", Value::Text(code.to_owned())),
        ("message", Value::Text(error.message.clone())),
    ]);
    if let Some(kind) = first {
        set(
            &mut value,
            "sentinel",
            Value::Text(kind.sentinel.to_owned()),
        );
    }
    if let Some(sdk_code) = sdk_code {
        set(&mut value, "sdkCode", Value::Text(sdk_code.to_owned()));
    }
    if let Some(status) = first.and_then(|kind| kind.status) {
        set(&mut value, "status", int(i64::from(status)));
    }
    let mut details = match sentinels.first() {
        Some((_, details)) => details.clone(),
        None => failure.details.clone(),
    };
    // A lock claim's refusal says when, and what wakes the call.
    let mut detail = |key: &str, item: Value| {
        let details = details.get_or_insert_with(|| map(Vec::new()));
        set(details, key, item);
    };
    if let Some(at) = error.retry_at {
        detail("retryAt", time(at.0));
    }
    if let Some(tick) = &error.lock_tick {
        detail("lockTick", to_wire(tick));
    }
    if !error.lock_handoffs.is_empty() {
        detail("lockHandoffs", to_wire(&error.lock_handoffs));
    }
    // A refused hook names its token and what holds it.
    if hook_refusal(&error.sentinel) {
        let holder = [
            ("token", error.token.as_deref()),
            (
                "runId",
                error.conflicting_run_id.as_ref().map(|run| run.0.as_str()),
            ),
            (
                "hookId",
                error
                    .claimed_by_hook_id
                    .as_ref()
                    .map(|hook| hook.0.as_str()),
            ),
        ];
        for (key, value) in holder {
            if let Some(value) = value {
                detail(key, Value::Text(value.to_owned()));
            }
        }
    }
    // An in-band refusal says where the run's log is.
    if let Some(seq) = error.seq {
        detail("seq", Value::Integer(Integer::from(seq)));
    }
    if let Some(seq_in_band) = error.seq_in_band {
        detail("seqInBand", Value::Integer(Integer::from(seq_in_band)));
    }
    if let Some(details) = details {
        set(&mut value, "details", details);
    }
    if let Some(run) = &error.conflicting_run_id {
        set(&mut value, "conflictingRunId", Value::Text(run.0.clone()));
    }
    if let Some(after) = error.retry_after {
        let nanos = i128::from(after.0) * NANOS_PER_MILLI;
        set(
            &mut value,
            "retryAfter",
            Value::Integer(Integer::try_from(nanos).unwrap_or(Integer::from(u64::MAX))),
        );
    }
    if sentinels.len() > 1 {
        let also = sentinels[1..]
            .iter()
            .map(|(sentinel, details)| {
                let mut kind = map(vec![("sentinel", Value::Text((*sentinel).to_owned()))]);
                if let Some(details) = details {
                    set(&mut kind, "details", details.clone());
                }
                kind
            })
            .collect();
        set(&mut value, "also", Value::Array(also));
    }
    // What the Rust core reads besides, which other clients ignore.
    if let Some(name) = &error.name {
        set(&mut value, "name", Value::Text(name.clone()));
    }
    if let Some(step) = &error.step_id {
        set(&mut value, "stepId", Value::Text(step.0.clone()));
    }
    value
}

/// Reads an RPC error as a World error. A failure that is also a usage
/// error is that error, as the Workflow SDK's client reports it.
pub(crate) fn world_error_from(value: &Value) -> WorldError {
    let code = text(value, "code").map_or(WorldErrorCode::Internal, parse_code);
    let message = text(value, "message").unwrap_or_default().to_owned();
    let mut sentinel = text(value, "sentinel").unwrap_or_default().to_owned();
    let also: Vec<&str> = match get(value, "also") {
        Some(Value::Array(items)) => items.iter().filter_map(|i| text(i, "sentinel")).collect(),
        _ => Vec::new(),
    };
    // A World error names one error: the first in the chain the SDK
    // reports as its own error, since a chain may name another first.
    if !reported(&sentinel)
        && let Some(other) = also.iter().find(|other| reported(other))
    {
        sentinel = (*other).to_owned();
    }
    if sentinel.is_empty() {
        sentinel = text(value, "sdkCode").unwrap_or_default().to_owned();
    }
    let name = text(value, "name").map(str::to_owned).or_else(|| {
        KINDS
            .iter()
            .find(|kind| kind.sentinel == sentinel)
            .and_then(|kind| kind.name)
            .map(str::to_owned)
    });
    let retry_after = integer(value, "retryAfter").map(|nanos| {
        Millis(
            u64::try_from((nanos + NANOS_PER_MILLI - 1).div_euclid(NANOS_PER_MILLI)).unwrap_or(0),
        )
    });
    let details = get(value, "details");
    let detail = |key: &str| details.and_then(|details| get(details, key));
    let detail_text = |key: &str| {
        details
            .filter(|_| hook_refusal(&sentinel))
            .and_then(|details| text(details, key))
            .filter(|value| !value.is_empty())
    };
    WorldError {
        code,
        message,
        sentinel: rust_sentinel(&sentinel).to_owned(),
        conflicting_run_id: text(value, "conflictingRunId")
            .filter(|run| !run.is_empty())
            .or_else(|| detail_text("runId"))
            .map(|run| RunId(run.to_owned())),
        token: detail_text("token").map(Into::into),
        claimed_by_hook_id: detail_text("hookId").map(|hook| Box::new(HookId(hook.to_owned()))),
        retry_after,
        step_id: text(value, "stepId").map(|step| step.to_owned().into()),
        name,
        retry_at: detail("retryAt")
            .map(|at| incoming(at.clone(), Some("retryAt")))
            .and_then(|at| at.deserialized().ok()),
        lock_tick: detail("lockTick").and_then(|tick| from_wire(tick.clone()).ok()),
        lock_handoffs: detail("lockHandoffs")
            .and_then(|list| from_wire(list.clone()).ok())
            .unwrap_or_default(),
        seq: detail("seq").and_then(|seq| from_wire(seq.clone()).ok()),
        seq_in_band: detail("seqInBand").and_then(|seq| from_wire(seq.clone()).ok()),
        status: integer(value, "status").and_then(|status| u16::try_from(status).ok()),
    }
}

/// The table's entry for a World error, by its sentinel, or by its name when
/// it has no sentinel.
fn kind_of(error: &WorldError) -> Option<&'static Kind> {
    if error.sentinel.is_empty() {
        let name = error.name.as_deref()?;
        return KINDS.iter().find(|kind| kind.name == Some(name));
    }
    let sentinel = rpc_sentinel(&error.sentinel);
    KINDS.iter().find(|kind| kind.sentinel == sentinel)
}

/// Reports whether a World error refuses a hook for a token another run
/// holds.
fn hook_refusal(sentinel: &str) -> bool {
    matches!(sentinel, "hook_conflict" | "hook_force_claimed")
}

/// Reports whether a client reports an RPC sentinel as an SDK error: one
/// with a name, or a usage error code.
fn reported(sentinel: &str) -> bool {
    sentinel.starts_with("usage_")
        || KINDS
            .iter()
            .any(|kind| kind.sentinel == sentinel && kind.name.is_some())
}

/// The HTTP status a client reports a World error with.
pub(crate) fn status(error: &WorldError) -> u16 {
    if let Some(status) = kind_of(error).and_then(|kind| kind.status) {
        return status;
    }
    match error.code {
        WorldErrorCode::NotFound => 404,
        WorldErrorCode::InvalidArgument => 400,
        WorldErrorCode::Conflict => 409,
        WorldErrorCode::Unimplemented => 501,
        WorldErrorCode::ResourceExhausted => 429,
        WorldErrorCode::TooEarly => 425,
        WorldErrorCode::Cancelled => 499,
        WorldErrorCode::DeadlineExceeded => 504,
        WorldErrorCode::Internal => 500,
    }
}

/// The RPC code of a World error code.
pub(crate) fn code_name(code: WorldErrorCode) -> &'static str {
    match code {
        WorldErrorCode::NotFound => "not_found",
        WorldErrorCode::InvalidArgument => "invalid_argument",
        WorldErrorCode::Conflict => "conflict",
        WorldErrorCode::Cancelled => "cancelled",
        WorldErrorCode::DeadlineExceeded => "deadline_exceeded",
        WorldErrorCode::TooEarly => "too_early",
        WorldErrorCode::ResourceExhausted => "resource_exhausted",
        WorldErrorCode::Unimplemented => "unimplemented",
        WorldErrorCode::Internal => "internal",
    }
}

fn parse_code(code: &str) -> WorldErrorCode {
    match code {
        "not_found" => WorldErrorCode::NotFound,
        "invalid_argument" => WorldErrorCode::InvalidArgument,
        "conflict" => WorldErrorCode::Conflict,
        "cancelled" => WorldErrorCode::Cancelled,
        "deadline_exceeded" => WorldErrorCode::DeadlineExceeded,
        "too_early" => WorldErrorCode::TooEarly,
        "resource_exhausted" => WorldErrorCode::ResourceExhausted,
        "unimplemented" => WorldErrorCode::Unimplemented,
        _ => WorldErrorCode::Internal,
    }
}

// Times.

/// Parses an RFC 3339 time to Unix milliseconds, dropping digits past
/// milliseconds.
pub(crate) fn parse_iso(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    if bytes.len() < 19 || bytes[4] != b'-' || bytes[7] != b'-' || bytes[13] != b':' {
        return None;
    }
    if !matches!(bytes[10], b'T' | b't' | b' ') || bytes[16] != b':' {
        return None;
    }
    let year = number(&text[0..4])?;
    let month = number(&text[5..7])?;
    let day = number(&text[8..10])?;
    let hour = number(&text[11..13])?;
    let minute = number(&text[14..16])?;
    let second = number(&text[17..19])?;
    let mut rest = &text[19..];
    let mut millis = 0;
    if let Some(fraction) = rest.strip_prefix('.') {
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return None;
        }
        for (i, digit) in fraction[..digits.min(3)].bytes().enumerate() {
            millis += i64::from(digit - b'0') * [100, 10, 1][i];
        }
        rest = &fraction[digits..];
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
            sign * (number(&rest[1..3])? * 60 + number(&rest[4..6])?)
        }
    };
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 {
        return None;
    }
    let seconds = days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second
        - offset * 60;
    Some(seconds * 1000 + millis)
}

/// Parses an HTTP date such as `Sun, 06 Nov 1994 08:49:37 GMT` to Unix
/// milliseconds.
#[cfg(feature = "vercel")]
pub(crate) fn parse_http_date(text: &str) -> Option<i64> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let (_, rest) = text.split_once(", ")?;
    let mut parts = rest.split(' ');
    let day = number(parts.next()?)?;
    let month_name = parts.next()?;
    let month = MONTHS.iter().position(|m| *m == month_name)? as i64 + 1;
    let year = number(parts.next()?)?;
    let mut clock = parts.next()?.split(':');
    let hour = number(clock.next()?)?;
    let minute = number(clock.next()?)?;
    let second = number(clock.next()?)?;
    if parts.next()? != "GMT" || parts.next().is_some() {
        return None;
    }
    Some((days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second) * 1000)
}

/// Formats Unix milliseconds as `Date.prototype.toISOString` does:
/// `2025-03-26T10:15:05.076Z`.
pub(crate) fn format_iso(millis: i64) -> String {
    let days = millis.div_euclid(86_400_000);
    let rest = millis.rem_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rest / 3_600_000,
        rest / 60_000 % 60,
        rest / 1000 % 60,
        rest % 1000
    )
}

fn number(text: &str) -> Option<i64> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// Days since 1970-01-01 of a proleptic Gregorian date, by Howard Hinnant's
/// `days_from_civil`.
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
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
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

// Stream frames.

/// A frame of a stream read or the stream socket: its meta and body.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Frame {
    pub(crate) meta: Value,
    pub(crate) body: Vec<u8>,
}

impl Frame {
    /// Returns a frame without a body.
    pub(crate) fn meta(meta: Value) -> Frame {
        Frame {
            meta,
            body: Vec::new(),
        }
    }

    /// Returns the frame's type.
    pub(crate) fn kind(&self) -> &str {
        text(&self.meta, "type").unwrap_or_default()
    }

    /// Encodes the frame.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let meta = encode(&self.meta);
        let mut out = Vec::with_capacity(8 + meta.len() + self.body.len());
        out.extend_from_slice(&(meta.len() as u32).to_be_bytes());
        out.extend_from_slice(&meta);
        out.extend_from_slice(&(self.body.len() as u32).to_be_bytes());
        out.extend_from_slice(&self.body);
        out
    }
}

/// Reads frames from bytes that arrive in pieces.
#[derive(Default)]
pub(crate) struct FrameReader {
    buffer: Vec<u8>,
}

impl FrameReader {
    /// Adds bytes, and returns the frames they complete.
    pub(crate) fn push(&mut self, bytes: &[u8]) -> Result<Vec<Frame>, String> {
        self.buffer.extend_from_slice(bytes);
        let mut frames = Vec::new();
        while let Some((meta, rest)) = length_prefixed(&self.buffer) {
            let Some((body, _)) = length_prefixed(rest) else {
                break;
            };
            let used = 8 + meta.len() + body.len();
            frames.push(Frame {
                meta: decode(meta)?,
                body: body.to_vec(),
            });
            self.buffer.drain(..used);
        }
        Ok(frames)
    }
}

/// Splits a chunks frame's body into its chunks.
pub(crate) fn split_chunks(mut body: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    let mut chunks = Vec::new();
    while !body.is_empty() {
        let (chunk, rest) = length_prefixed(body).ok_or("a chunk is cut off")?;
        chunks.push(chunk.to_vec());
        body = rest;
    }
    Ok(chunks)
}

/// Joins chunks into a chunks frame's body.
pub(crate) fn join_chunks<'a>(chunks: impl IntoIterator<Item = &'a [u8]>) -> Vec<u8> {
    let mut out = Vec::new();
    for chunk in chunks {
        out.extend_from_slice(&(chunk.len() as u32).to_be_bytes());
        out.extend_from_slice(chunk);
    }
    out
}

/// Returns the bytes a big-endian u32 length prefixes, and the rest.
fn length_prefixed(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let length = u32::from_be_bytes(bytes.get(..4)?.try_into().ok()?) as usize;
    let rest = &bytes[4..];
    (rest.len() >= length).then(|| rest.split_at(length))
}

/// Compares secrets in time that does not depend on where they differ.
pub(crate) fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut difference = a.len() ^ b.len();
    for (index, byte) in a.iter().enumerate() {
        difference |= usize::from(byte ^ b.get(index).copied().unwrap_or(!byte));
    }
    difference == 0
}
