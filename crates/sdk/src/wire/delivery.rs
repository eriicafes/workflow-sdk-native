//! Deliveries: queue messages to and from the Workflow SDK's message JSON,
//! and the flow route requests that carry them.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use ciborium::value::Value;
use workflow_sdk_rs_core::protocol::queue::{
    HealthCheckPayload, LockTickPayload, QueueHandlerResult, QueueMeta, QueuePayload,
    WorkflowInvokePayload, queue_workflow_name,
};
use workflow_sdk_rs_core::protocol::time::Timestamp;

use super::cbor_x::{self, field, normalize, set_field, take_field};
use super::{get, int, map, same};
use crate::Error;
use crate::worlds::BoundExecutor;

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
        && let Some(millis) = until.as_text().and_then(super::parse_iso)
    {
        *until = int(millis);
    }
    let body = map(vec![
        ("payload", payload),
        ("queueName", Value::Text(queue_name.to_owned())),
    ]);
    Envelope::decode(&super::encode(&body)).map(|envelope| envelope.payload)
}

/// Returns the JSON a flow route receives for a message.
pub(crate) fn encode_message(message: &QueuePayload, queue_name: &str) -> serde_json::Value {
    let envelope = Envelope {
        payload: message.clone(),
        queue_name: queue_name.to_owned(),
        deployment_id: None,
    };
    let value = super::decode(&envelope.encode()).unwrap_or(Value::Null);
    get(&value, "payload")
        .cloned()
        .map_or(serde_json::Value::Null, message_json)
}

/// A message body: its payload, the queue it was sent to, and the
/// deployment it was addressed to when the sender named one.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Envelope {
    /// The payload.
    pub(crate) payload: QueuePayload,
    /// The queue the message was sent to.
    pub(crate) queue_name: String,
    /// The deployment the sender addressed it to.
    pub(crate) deployment_id: Option<String>,
}

impl Envelope {
    /// Encodes the envelope as the SDK's CBOR transport does.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let payload = payload_value(&self.payload);
        let mut entries = vec![
            ("payload", payload),
            ("queueName", Value::Text(self.queue_name.clone())),
        ];
        if let Some(deployment) = &self.deployment_id {
            entries.push(("deploymentId", Value::Text(deployment.clone())));
        }
        let mut out = Vec::new();
        cbor_x::encode(&map(entries), &mut out);
        out
    }

    /// Decodes a message body: CBOR, else JSON.
    pub(crate) fn decode(body: &[u8]) -> Result<Envelope, String> {
        let value = match cbor_x::decode(body) {
            Ok(value) if value.is_map() => value,
            _ => serde_json::from_slice(body)
                .map(cbor_x::from_json)
                .map_err(|error| format!("message body is neither CBOR nor JSON: {error}"))?,
        };
        let mut value = value;
        let queue_name = take_field(&mut value, "queueName")
            .and_then(|name| name.into_text().ok())
            .ok_or("message has no queueName")?;
        let deployment_id = take_field(&mut value, "deploymentId")
            .and_then(|deployment| deployment.into_text().ok())
            .filter(|deployment| !deployment.is_empty());
        let payload = normalize(take_field(&mut value, "payload").ok_or("message has no payload")?);
        let payload = if field(&payload, "__healthCheck") == Some(&Value::Bool(true)) {
            let text = |name| {
                field(&payload, name)
                    .and_then(Value::as_text)
                    .map(str::to_owned)
            };
            QueuePayload::HealthCheck(HealthCheckPayload {
                correlation_id: text("correlationId").ok_or("health check has no correlationId")?,
                probe_run_id: text("probeRunId"),
                run_id: text("runId"),
                ..HealthCheckPayload::default()
            })
        } else if field(&payload, "__lockTick") == Some(&Value::Bool(true)) {
            let tick: LockTickPayload = payload
                .deserialized()
                .map_err(|error| format!("invalid lock tick: {error}"))?;
            QueuePayload::LockTick(tick)
        } else {
            if queue_workflow_name(&queue_name).is_none() {
                return Err(format!("{queue_name} is not a workflow's queue"));
            }
            QueuePayload::Invoke(Box::new(invoke_message(payload)?))
        };
        Ok(Envelope {
            payload,
            queue_name,
            deployment_id,
        })
    }
}

/// The payload of a message, as the SDK's CBOR transport writes it.
fn payload_value(payload: &QueuePayload) -> Value {
    let mut value = Value::serialized(payload).unwrap_or(Value::Map(Vec::new()));
    if let Some(hook) = value
        .as_map_mut()
        .and_then(|entries| {
            entries
                .iter_mut()
                .find(|(key, _)| key.as_text() == Some("runInput"))
        })
        .and_then(|(_, input)| input.as_map_mut())
        .and_then(|entries| {
            entries
                .iter_mut()
                .find(|(key, _)| key.as_text() == Some("startHook"))
        })
        .map(|(_, hook)| hook)
        && let Some(until) = field(hook, "tokenRetentionUntil")
            .and_then(Value::as_integer)
            .and_then(|until| i64::try_from(until).ok())
    {
        set_field(hook, "tokenRetentionUntil", cbor_x::date(until));
    }
    tag_bytes(&mut value);
    value
}

/// Reads a run's message.
fn invoke_message(mut payload: Value) -> Result<WorkflowInvokePayload, String> {
    let run_id = field(&payload, "runId")
        .and_then(Value::as_text)
        .map(str::to_owned)
        .ok_or("message has no runId")?;
    if let Some(mut context) = take_field(&mut payload, "runContext") {
        if field(&context, "rootRunId").is_none() {
            set_field(&mut context, "rootRunId", Value::Text(run_id));
        }
        set_field(&mut payload, "runContext", context);
    }
    if field(&payload, "recovery") != Some(&Value::Bool(true)) {
        take_field(&mut payload, "recovery");
    }
    payload
        .deserialized()
        .map_err(|error| format!("invalid workflow message: {error}"))
}

/// Tags byte strings as `cbor-x` writes a `Uint8Array`: tag 64.
fn tag_bytes(value: &mut Value) {
    match value {
        Value::Bytes(bytes) => {
            *value = Value::Tag(64, Box::new(Value::Bytes(std::mem::take(bytes))));
        }
        Value::Array(items) => items.iter_mut().for_each(tag_bytes),
        Value::Map(entries) => entries.iter_mut().for_each(|(_, item)| tag_bytes(item)),
        _ => {}
    }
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
            serde_json::Value::String(super::format_iso(millis))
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
        other => super::to_json(other, None),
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
            .and_then(super::parse_iso)
            .map(Timestamp),
    })
}

/// Answers a request to a flow route: executes the delivery it carries, for
/// a queue under `prefix`.
pub(crate) async fn serve(
    executor: &BoundExecutor,
    prefix: &str,
    request: &http::Request<Bytes>,
) -> http::Response<Bytes> {
    let (status, body) = match read_delivery(prefix, request) {
        Ok(delivery) => outcome_response(&run_delivery(executor, delivery).await),
        Err((status, error)) => (status, serde_json::json!({ "error": error })),
    };
    respond(status, &body)
}

/// Executes a flow route's delivery.
async fn run_delivery(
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
        request_id: None,
        invocation_started_at: None,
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
        .body(Bytes::from(super::json_text(body)))
        .expect("a valid response")
}

/// Why posting a delivery failed.
#[cfg(any(feature = "server", feature = "local", feature = "postgres"))]
#[derive(Debug)]
pub(crate) enum PostError {
    /// The flow route gave no complete response, as when nothing listens at
    /// its URL.
    NoResponse(reqwest::Error),
    /// The flow route refused the delivery's credentials.
    Unauthorized,
    /// The flow route answered with another failure.
    Status(http::StatusCode, String),
}

#[cfg(any(feature = "server", feature = "local", feature = "postgres"))]
impl std::fmt::Display for PostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PostError::NoResponse(error) => write!(f, "the flow route did not respond: {error}"),
            PostError::Unauthorized => {
                f.write_str("the flow route refused the delivery's credentials")
            }
            PostError::Status(status, body) => {
                write!(f, "the flow route answered {status}: {body}")
            }
        }
    }
}

/// Posts a delivery, whose message is the JSON `body`, with `request`, a POST
/// to a flow route, and reads the route's answer. The delivery's headers
/// replace the request's own.
#[cfg(any(feature = "server", feature = "local", feature = "postgres"))]
pub(crate) async fn post(
    request: reqwest::RequestBuilder,
    body: impl Into<reqwest::Body>,
    meta: &QueueMeta,
) -> Result<QueueHandlerResult, PostError> {
    let mut headers = http::HeaderMap::new();
    let mut set = |name: &'static str, value: &str| {
        if let Ok(value) = http::HeaderValue::from_str(value) {
            headers.insert(name, value);
        }
    };
    set("content-type", "application/json");
    set("x-vqs-queue-name", &meta.queue_name);
    set("x-vqs-message-id", &meta.message_id);
    set("x-vqs-message-attempt", &meta.attempt.max(1).to_string());
    if meta.delivery_count > 0 {
        set(
            "x-vqs-message-delivery-count",
            &meta.delivery_count.to_string(),
        );
    }
    if let Some(at) = meta.created_at {
        set("x-vqs-message-created-at", &super::format_iso(at.0));
    }
    let response = request
        .headers(headers)
        .body(body)
        .send()
        .await
        .map_err(PostError::NoResponse)?;
    let status = response.status();
    let body = response.bytes().await.map_err(PostError::NoResponse)?;
    if status == http::StatusCode::UNAUTHORIZED {
        return Err(PostError::Unauthorized);
    }
    if !status.is_success() {
        let body = String::from_utf8_lossy(&body[..body.len().min(512)]);
        return Err(PostError::Status(status, body.trim().to_owned()));
    }
    let seconds = serde_json::from_slice::<serde_json::Value>(&body)
        .ok()
        .and_then(|json| json.get("timeoutSeconds")?.as_f64())
        .filter(|seconds| *seconds >= 0.0);
    Ok(QueueHandlerResult {
        timeout_seconds: seconds.map(|seconds| seconds.min(MAX_REDELIVERY_SECONDS as f64)),
    })
}
