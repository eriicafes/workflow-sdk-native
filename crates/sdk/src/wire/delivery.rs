//! Deliveries: queue messages to and from the Workflow SDK's message JSON,
//! and the flow route requests that carry them.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use ciborium::value::Value;
use workflow_native_core::protocol::queue::{QueueHandlerResult, QueueMeta, QueuePayload};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_world_vercel::queue::Envelope;

use super::{self as wire, get, int, map, same};
use crate::Error;
use crate::world::BoundExecutor;

/// The longest a delivery is put off for.
pub(crate) const MAX_REDELIVERY_SECONDS: u64 = 15 * 60;

/// Reads a message from the JSON a flow route receives, with byte values as
/// `{"__type":"Uint8Array","data":"<base64>"}` and dates as ISO strings.
pub(crate) fn decode_message(
    queue_name: &str,
    message: serde_json::Value,
) -> Result<QueuePayload, String> {
    let mut payload = revive(message);
    if let Some(Value::Map(run)) = get_mut(&mut payload, "runInput")
        && let Some((_, Value::Map(hook))) = run
            .iter_mut()
            .find(|(k, _)| k.as_text() == Some("startHook"))
        && let Some((_, until)) = hook
            .iter_mut()
            .find(|(k, _)| k.as_text() == Some("tokenRetentionUntil"))
        && let Some(millis) = until.as_text().and_then(wire::parse_iso)
    {
        *until = int(millis);
    }
    let body = map(vec![
        ("payload", payload),
        ("queueName", Value::Text(queue_name.to_owned())),
    ]);
    Envelope::decode(&wire::encode(&body)).map(|envelope| envelope.payload)
}

/// Returns the JSON a flow route receives for a message.
pub(crate) fn encode_message(message: &QueuePayload, queue_name: &str) -> serde_json::Value {
    let envelope = Envelope {
        payload: message.clone(),
        queue_name: queue_name.to_owned(),
        deployment_id: None,
    };
    let value = wire::decode(&envelope.encode()).unwrap_or(Value::Null);
    get(&value, "payload")
        .cloned()
        .map_or(serde_json::Value::Null, message_json)
}

/// The value of a map's field.
fn get_mut<'a>(value: &'a mut Value, name: &str) -> Option<&'a mut Value> {
    value
        .as_map_mut()?
        .iter_mut()
        .find(|(key, _)| key.as_text() == Some(name))
        .map(|(_, item)| item)
}

/// A JSON value with its byte values revived.
pub(crate) fn revive(json: serde_json::Value) -> Value {
    match json {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => int(i),
            (_, Some(u)) => Value::Integer(u.into()),
            _ => Value::Float(n.as_f64().unwrap_or_default()),
        },
        serde_json::Value::String(text) => Value::Text(text),
        serde_json::Value::Array(items) => Value::Array(items.into_iter().map(revive).collect()),
        serde_json::Value::Object(entries) => {
            if entries.get("__type").and_then(serde_json::Value::as_str) == Some("Uint8Array")
                && let Some(data) = entries.get("data").and_then(serde_json::Value::as_str)
                && let Ok(bytes) = STANDARD.decode(data)
            {
                return Value::Bytes(bytes);
            }
            Value::Map(
                entries
                    .into_iter()
                    .map(|(name, item)| (Value::Text(name), revive(item)))
                    .collect(),
            )
        }
    }
}

/// A CBOR value as a flow route's message JSON writes it.
fn message_json(value: Value) -> serde_json::Value {
    match value {
        Value::Bytes(bytes) => serde_json::json!({
            "__type": "Uint8Array",
            "data": STANDARD.encode(bytes),
        }),
        // A date, as `JSON.stringify` writes one.
        Value::Tag(1, inner) => {
            let millis = match *inner {
                Value::Integer(seconds) => i128::from(seconds) as i64 * 1000,
                Value::Float(seconds) => (seconds * 1000.0).round() as i64,
                _ => 0,
            };
            serde_json::Value::String(wire::format_iso(millis))
        }
        // A whole number, as `JSON.stringify` writes one.
        Value::Float(f) if f.fract() == 0.0 && f.abs() < 9_007_199_254_740_992.0 => {
            serde_json::Value::from(f as i64)
        }
        Value::Tag(_, inner) => message_json(*inner),
        Value::Array(items) => {
            serde_json::Value::Array(items.into_iter().map(message_json).collect())
        }
        Value::Map(entries) => serde_json::Value::Object(
            entries
                .into_iter()
                .filter_map(|(name, item)| Some((name.into_text().ok()?, message_json(item))))
                .collect(),
        ),
        other => wire::to_json(other, None),
    }
}

/// A delivery to a flow route, read from its request.
#[derive(Debug)]
pub(crate) struct FlowRequest {
    /// The message's JSON.
    pub(crate) message: serde_json::Value,
    /// The queue it was sent to.
    pub(crate) queue_name: String,
    /// Its ID.
    pub(crate) message_id: String,
    /// The attempt, from 1.
    pub(crate) attempt: u32,
    /// How many times it was delivered.
    pub(crate) delivery_count: u32,
    /// When it was sent.
    pub(crate) created_at: Option<Timestamp>,
}

/// Reports whether a request carries `token` as its bearer token. An empty
/// token matches no request.
pub(crate) fn has_bearer(headers: &http::HeaderMap, token: &str) -> bool {
    let sent = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    !token.is_empty() && sent.is_some_and(|sent| same(sent, token))
}

/// Reads a delivery as the Workflow SDK's queue handler does, or the
/// status it refuses it with: 405 for a method other than POST, and 400
/// without a queue name or message ID, for a queue not under `prefix`, or
/// for a body that is not JSON.
pub(crate) fn read_delivery(
    prefix: &str,
    request: &http::Request<Bytes>,
) -> Result<FlowRequest, (u16, String)> {
    if request.method() != http::Method::POST {
        return Err((405, "method not allowed".into()));
    }
    let header = |name: &str| {
        request
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
    };
    let (Some(queue_name), Some(message_id)) =
        (header("x-vqs-queue-name"), header("x-vqs-message-id"))
    else {
        return Err((400, "missing x-vqs-queue-name or x-vqs-message-id".into()));
    };
    if !queue_name.starts_with(prefix) {
        return Err((400, format!("{queue_name} is not a queue under {prefix}")));
    }
    let json: serde_json::Value = serde_json::from_slice(request.body())
        .map_err(|error| (400, format!("the body is not JSON: {error}")))?;
    let attempt = header("x-vqs-message-attempt")
        .and_then(|value| value.parse().ok())
        .unwrap_or(1);
    Ok(FlowRequest {
        message: json,
        queue_name: queue_name.to_owned(),
        message_id: message_id.to_owned(),
        attempt,
        delivery_count: header("x-vqs-message-delivery-count")
            .and_then(|value| value.parse().ok())
            .unwrap_or(attempt),
        created_at: header("x-vqs-message-created-at")
            .and_then(wire::parse_iso)
            .map(Timestamp),
    })
}

/// Executes a flow route's delivery.
pub(crate) async fn run_delivery(
    executor: &BoundExecutor,
    delivery: FlowRequest,
) -> Result<QueueHandlerResult, Error> {
    let meta = QueueMeta {
        queue_name: delivery.queue_name,
        message_id: delivery.message_id,
        attempt: delivery.attempt,
        delivery_count: delivery.delivery_count,
        created_at: delivery.created_at,
        deployment_id: String::new(),
    };
    let message = decode_message(&meta.queue_name, delivery.message).map_err(Error::new)?;
    executor.execute(message, meta).await
}

/// The flow route's answer to a delivery's result: `{"timeoutSeconds": n}`
/// to deliver it again after `n` seconds, `{"ok": true}` when it is done, and
/// 500 when it failed.
pub(crate) fn outcome_response(
    result: &Result<QueueHandlerResult, Error>,
) -> (u16, serde_json::Value) {
    match result {
        Ok(QueueHandlerResult {
            timeout_seconds: Some(seconds),
        }) => (
            200,
            serde_json::json!({ "timeoutSeconds": seconds.max(0.0).ceil() as u64 }),
        ),
        Ok(_) => (200, serde_json::json!({ "ok": true })),
        Err(error) => (500, serde_json::json!({ "error": error.to_string() })),
    }
}

/// Answers a flow route request.
pub(crate) fn respond(status: u16, body: &serde_json::Value) -> http::Response<Bytes> {
    http::Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Bytes::from(wire::json_text(body)))
        .expect("a valid response")
}
