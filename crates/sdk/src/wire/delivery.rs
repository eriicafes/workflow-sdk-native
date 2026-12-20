//! Deliveries: queue messages to and from the Workflow SDK's message JSON,
//! and the flow route requests that carry them.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use ciborium::value::Value;
use workflow_native_core::protocol::SPEC_VERSION;
use workflow_native_core::protocol::queue::{DeliveryInfo, QueueMessage};
use workflow_native_core::protocol::time::{Millis, Timestamp};
use workflow_native_core::protocol::worker::DeliveryOutcome;
use workflow_native_world_vercel::queue::{self as vqs, Envelope, Payload};

use super::{
    self as wire, drop_empty, fill, from_wire, get, incoming, int, map, same, set, take, text,
};
use crate::world::{BoundExecutor, Delivery};

/// The prefix of the queues a flow route serves.
pub(crate) const FLOW_PREFIX: &str = "__wkf_workflow_";

/// The longest a delivery is put off for.
pub(crate) const MAX_REDELIVERY_SECONDS: u64 = 15 * 60;

/// Reads `queue.queue`'s input as a queue message: the SDK message it
/// carries in `sdkMessage`, with the fields the queue keeps outside it, or,
/// for a message without one, its fields.
pub(crate) fn queue_message(input: Value) -> Result<QueueMessage, String> {
    let mut input = incoming(input, None);
    let sdk = take(&mut input, "sdkMessage");
    for key in ["messageId", "attempt", "deliveryCount", "createdAt"] {
        take(&mut input, key);
    }
    if let Some(Value::Bytes(sdk)) = sdk {
        let json: serde_json::Value = serde_json::from_slice(&sdk)
            .map_err(|error| format!("sdkMessage is not JSON: {error}"))?;
        let queue_name = json
            .get("queueName")
            .and_then(serde_json::Value::as_str)
            .or_else(|| text(&input, "queueName"))
            .unwrap_or_default()
            .to_owned();
        let message = json.get("message").cloned().unwrap_or_default();
        let mut message = match decode_sdk(&queue_name, message)? {
            Payload::Invoke(message) => *message,
            _ => return Err("sdkMessage is not a run's message".into()),
        };
        overlay(&mut message, &input);
        message.queue_name = queue_name;
        return Ok(message);
    }
    let environment = take(&mut input, "runEnvironment");
    if let Some(mut run) = take(&mut input, "runInput") {
        take(&mut run, "runId");
        take(&mut run, "fromRunStarted");
        fill(&mut run, "input", Value::Bytes(Vec::new()));
        let workflow = text(&input, "workflowName").unwrap_or_default().to_owned();
        fill(&mut run, "workflowName", Value::Text(workflow));
        let spec = wire::integer(&input, "runSpecVersion")
            .filter(|spec| *spec > 0)
            .unwrap_or(SPEC_VERSION.into());
        fill(&mut run, "specVersion", int(spec as i64));
        if let Some(environment) = environment {
            set(&mut run, "environment", environment);
        }
        set(&mut input, "runInput", run);
    }
    drop_empty(&mut input, &["stepId"]);
    fill(&mut input, "runId", Value::Text(String::new()));
    fill(&mut input, "workflowName", Value::Text(String::new()));
    from_wire(input)
}

/// Returns a queue message as `queue.queue`'s input: its fields, and the
/// SDK message a server delivers back in `sdkMessage`.
pub(crate) fn queue_input(message: &QueueMessage) -> Value {
    let queue_name = queue_name_of(message);
    let mut value = wire::to_wire(message);
    take(&mut value, "delivery");
    set(&mut value, "queueName", Value::Text(queue_name.clone()));
    if let Some(run) = &message.run_input {
        set(
            &mut value,
            "runEnvironment",
            Value::Text(run.environment.clone()),
        );
    }
    let sdk = serde_json::json!({
        "queueName": queue_name.clone(),
        "message": encode_sdk(Payload::Invoke(Box::new(message.clone())), &queue_name),
    });
    set(
        &mut value,
        "sdkMessage",
        Value::Bytes(wire::json_text(&sdk)),
    );
    value
}

/// The queue of a message: its own, or its workflow's.
pub(crate) fn queue_name_of(message: &QueueMessage) -> String {
    if message.queue_name.is_empty() {
        vqs::queue_name(&message.workflow_name, "")
    } else {
        message.queue_name.clone()
    }
}

/// Sets the fields a queue keeps outside the SDK message.
fn overlay(message: &mut QueueMessage, input: &Value) {
    if let Some(Value::Integer(at)) = get(input, "notBefore") {
        message.not_before = Some(Timestamp(i128::from(*at) as i64));
    }
    if let Some(key) = text(input, "idempotencyKey") {
        message.idempotency_key = key.to_owned();
    }
    if let Some(deployment) = text(input, "deploymentId").filter(|d| !d.is_empty()) {
        message.deployment_id = deployment.to_owned();
    }
    if let Some(retention) = wire::integer(input, "retention").filter(|r| *r > 0) {
        message.retention = Some(Millis(retention as u64));
    }
    if let Some(count) = wire::integer(input, "replayDivergenceCount").filter(|c| *c > 0) {
        message.replay_divergence_count = count as u32;
    }
    if let Some(run) = text(input, "runId").filter(|run| !run.is_empty()) {
        message.run_id = run.into();
    }
}

/// Reads an SDK message's JSON, with byte values as
/// `{"__type":"Uint8Array","data":"<base64>"}`.
pub(crate) fn decode_sdk(queue_name: &str, message: serde_json::Value) -> Result<Payload, String> {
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

/// Returns an SDK message's JSON.
pub(crate) fn encode_sdk(payload: Payload, queue_name: &str) -> serde_json::Value {
    let envelope = Envelope {
        payload,
        queue_name: queue_name.to_owned(),
        deployment_id: None,
    };
    let value = wire::decode(&envelope.encode()).unwrap_or(Value::Null);
    get(&value, "payload")
        .cloned()
        .map_or(serde_json::Value::Null, sdk_json)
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

/// A CBOR value as the SDK's message JSON writes it.
fn sdk_json(value: Value) -> serde_json::Value {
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
        Value::Tag(_, inner) => sdk_json(*inner),
        Value::Array(items) => serde_json::Value::Array(items.into_iter().map(sdk_json).collect()),
        Value::Map(entries) => serde_json::Value::Object(
            entries
                .into_iter()
                .filter_map(|(name, item)| Some((name.into_text().ok()?, sdk_json(item))))
                .collect(),
        ),
        other => wire::to_json(other, None),
    }
}

/// A delivery to a flow route, read from its request.
#[derive(Debug)]
pub(crate) struct FlowRequest {
    /// The message, as its JSON reads with byte values revived.
    pub(crate) message: Value,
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
        message: revive(json),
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
) -> DeliveryOutcome {
    let info = DeliveryInfo {
        message_id: delivery.message_id.clone(),
        attempt: delivery.attempt,
        delivery_count: delivery.delivery_count,
        created_at: delivery.created_at,
    };
    let body = map(vec![
        ("payload", delivery.message),
        ("queueName", Value::Text(delivery.queue_name.clone())),
    ]);
    let payload = match Envelope::decode(&wire::encode(&body)) {
        Ok(envelope) => envelope.payload,
        Err(message) => return DeliveryOutcome::Retry { message },
    };
    match payload {
        Payload::Invoke(message) => {
            let mut message = *message;
            message.queue_name = delivery.queue_name;
            message.delivery = Some(info);
            executor
                .execute(Delivery {
                    message,
                    lock_tick: None,
                })
                .await
        }
        Payload::LockTick(tick) => {
            let message = QueueMessage {
                delivery: Some(info),
                ..QueueMessage::default()
            };
            executor
                .execute(Delivery {
                    message,
                    lock_tick: Some(tick),
                })
                .await
        }
        Payload::HealthCheck(_) => DeliveryOutcome::Ack,
    }
}

/// The flow route's answer to a delivery's outcome: `{"timeoutSeconds": n}`
/// to deliver it again after `n` seconds, `{"ok": true}` when it is done, and
/// 500 when it failed.
pub(crate) fn outcome_response(outcome: &DeliveryOutcome) -> (u16, serde_json::Value) {
    match outcome {
        DeliveryOutcome::Ack => (200, serde_json::json!({ "ok": true })),
        DeliveryOutcome::Redeliver { after } => (
            200,
            serde_json::json!({ "timeoutSeconds": after.0.div_ceil(1000) }),
        ),
        DeliveryOutcome::Retry { message } => (500, serde_json::json!({ "error": message })),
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
