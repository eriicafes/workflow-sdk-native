//! The frame an event write sends: `splitEventDataForV4` and
//! `buildPostFrameMeta` of `@workflow/world-vercel`.

use ciborium::value::Value;
use workflow_sdk_rs_protocol::event::{CreateEventRequest, EventType};
use workflow_sdk_rs_protocol::time::Timestamp;

use crate::wire::cbor_x::{Map, date, field};

/// The keys of a frame's meta, in the order the SDK writes them.
const ORDER: &[&str] = &[
    "eventType",
    "specVersion",
    "executorSpecVersion",
    "correlationId",
    "vercelId",
    "computeInstanceId",
    "stepCreatedAt",
    "occurredAt",
    "consumedThrough",
    "remoteRefBehavior",
    "eventsRemoteRefBehavior",
    "deploymentId",
    "workflowName",
    "stepName",
    "attempt",
    "resumeAt",
    "retryAfter",
    "hookToken",
    "hookTokenRetentionUntil",
    "hookIsWebhook",
    "hookIsSystem",
    "hookForce",
    "resumeId",
    "errorCode",
    "cancelReason",
    "ownerMessageId",
    "executionContext",
    "attributes",
    "startHook",
    "changes",
    "writer",
    "allowReservedAttributes",
    "encryptionPublicKey",
    "dynamicWorkflowCode",
    "dynamicWorkflowCodeRef",
    "ttfs",
    "stso",
    "stepCount",
    "eventCount",
    "rsfs",
    "finalSchedulingReplay",
    "optimizations",
    "sinceCursor",
    "skipPreload",
    "maxSlot",
    "replayDivergenceCount",
    "replayDivergenceEventIds",
    "resumePayloadDigest",
    "viaStepDispatch",
    "inBand",
    "expectedSeqInBand",
    "inline",
    "creatorMessageId",
    "rateKey",
    "rateLimit",
    "ratePeriodMs",
    "rateBurst",
    "rateExpiresAt",
    "rateCreatedSlot",
    "rateAllowReservedKey",
    "lockKey",
    "lockConcurrency",
    "lockLeaseTtlMs",
    "lockTicks",
    "lockAllowReservedKey",
    "lockCreatedSlot",
    "lockFencingToken",
    "lockAcquiredSlot",
];

/// The fields of one event write beside its event.
#[derive(Default)]
pub(crate) struct Params {
    /// `executorSpecVersion`, on `run_started` only.
    pub(crate) executor_spec_version: Option<u32>,
    /// When the write happened: the caller's, else the clock's.
    pub(crate) occurred_at: Timestamp,
    /// `remoteRefBehavior`.
    pub(crate) remote_ref_behavior: &'static str,
    /// `stepCreatedAt`, in Unix milliseconds as a number.
    pub(crate) step_created_at: Option<Timestamp>,
    /// `maxSlot`: the events the writer holds.
    pub(crate) max_slot: Option<u64>,
    /// `expectedSeqInBand` of an in-band write.
    pub(crate) in_band: Option<u64>,
    /// `resumeId`.
    pub(crate) resume_id: Option<String>,
    /// `resumePayloadDigest`.
    pub(crate) resume_payload_digest: Option<String>,
    /// `skipPreload`, on a materialized `run_started`.
    pub(crate) skip_preload: bool,
    /// `replayDivergenceCount` and `replayDivergenceEventIds`: the replays
    /// of the writer's delivery that diverged, as telemetry.
    pub(crate) replay_divergence: Option<(u32, Vec<String>)>,
    /// The workflow a batch's payload frames take when they name none.
    pub(crate) workflow_name: Option<String>,
}

/// Splits an event into its frame's meta, in the SDK's key order, and its
/// body, the raw payload.
pub(crate) fn split(event: &CreateEventRequest, params: &Params) -> (Map, Vec<u8>) {
    let event_type = event.kind.event_type();
    let serialized = Value::serialized(&event.kind).unwrap_or(Value::Null);
    let empty = Value::Map(Vec::new());
    let data = field(&serialized, "data")
        .filter(|data| data.is_map())
        .unwrap_or(&empty);
    let mut bag: Vec<(String, Value)> = Vec::new();
    let mut put = |key: &str, value: Value| bag.push((key.to_owned(), value));

    put("eventType", Value::Text(event_type.as_str().into()));
    put("specVersion", Value::Integer(event.spec_version.into()));
    if let Some(version) = params.executor_spec_version {
        put("executorSpecVersion", Value::Integer(version.into()));
    }
    if !event.correlation_id.is_empty() {
        put("correlationId", Value::Text(event.correlation_id.clone()));
    }
    if let Some(at) = params.step_created_at {
        let starts = event_type == EventType::StepStarted
            && field(data, "attempt").and_then(Value::as_integer) == Some(1.into())
            && field(data, "input").is_none();
        if starts {
            put("stepCreatedAt", Value::Integer(at.0.into()));
        }
    }
    put("occurredAt", date(params.occurred_at.0));
    put(
        "remoteRefBehavior",
        Value::Text(params.remote_ref_behavior.into()),
    );
    if let Some(id) = &params.resume_id {
        put("resumeId", Value::Text(id.clone()));
    }
    if let Some(digest) = &params.resume_payload_digest {
        put("resumePayloadDigest", Value::Text(digest.clone()));
    }
    if params.skip_preload {
        put("skipPreload", Value::Bool(true));
    }
    if let Some(slots) = params.max_slot {
        put("maxSlot", Value::Integer(slots.into()));
    }
    if let Some((count, ids)) = &params.replay_divergence {
        put("replayDivergenceCount", Value::Integer((*count).into()));
        if !ids.is_empty() {
            let ids = ids.iter().map(|id| Value::Text(id.clone())).collect();
            put("replayDivergenceEventIds", Value::Array(ids));
        }
    }
    if let Some(expected) = params.in_band {
        put("inBand", Value::Bool(true));
        put("expectedSeqInBand", Value::Integer(expected.into()));
    }

    data_fields(event_type, data, &mut put);
    let payload = payload_field(event_type)
        .and_then(|name| field(data, name))
        .and_then(Value::as_bytes)
        .cloned();
    if let Some(name) = &params.workflow_name
        && payload.is_some()
        && !bag.iter().any(|(key, _)| key == "workflowName")
    {
        bag.push(("workflowName".into(), Value::Text(name.clone())));
    }

    let mut meta = Map::new();
    for key in ORDER {
        if let Some((_, value)) = bag.iter().find(|(name, _)| name == key) {
            meta.push(((*key).to_owned(), value.clone()));
        }
    }
    (meta, payload.unwrap_or_default())
}

/// The field of an event type's data the frame body carries.
pub(crate) fn payload_field(event_type: EventType) -> Option<&'static str> {
    use EventType::*;
    match event_type {
        RunCreated | RunStarted | StepCreated | StepStarted => Some("input"),
        RunCompleted => Some("output"),
        RunFailed | StepFailed | StepRetrying => Some("error"),
        StepCompleted => Some("result"),
        HookCreated => Some("metadata"),
        HookReceived => Some("payload"),
        _ => None,
    }
}

/// Copies the data fields the SDK sends in the meta.
fn data_fields(event_type: EventType, data: &Value, put: &mut impl FnMut(&str, Value)) {
    let text = |name: &str| field(data, name).filter(|v| v.is_text()).cloned();
    let number = |name: &str| {
        field(data, name)
            .filter(|v| v.is_integer() || v.is_float())
            .cloned()
    };
    let boolean = |name: &str| field(data, name).filter(|v| v.is_bool()).cloned();
    let time = |name: &str| field(data, name).and_then(millis).map(date);
    let object = |name: &str| field(data, name).filter(|v| v.is_map()).cloned();

    for name in ["deploymentId", "workflowName", "stepName"] {
        if let Some(value) = text(name) {
            put(name, value);
        }
    }
    if let Some(value) = number("attempt") {
        put("attempt", value);
    }
    if let Some(value) = time("resumeAt") {
        put("resumeAt", value);
    }
    if let Some(value) = time("retryAfter") {
        put("retryAfter", value);
    }
    if let Some(value) = text("token") {
        put("hookToken", value);
    }
    if let Some(value) = time("tokenRetentionUntil") {
        put("hookTokenRetentionUntil", value);
    }
    if let Some(value) = boolean("isWebhook") {
        put("hookIsWebhook", value);
    }
    if let Some(value) = boolean("isSystem") {
        put("hookIsSystem", value);
    }
    if field(data, "force") == Some(&Value::Bool(true)) {
        put("hookForce", Value::Bool(true));
    }
    for name in ["errorCode", "cancelReason", "ownerMessageId"] {
        if let Some(value) = text(name) {
            put(name, value);
        }
    }
    for name in ["executionContext", "attributes"] {
        if let Some(value) = object(name) {
            put(name, value);
        }
    }
    if let Some(value) = field(data, "changes").filter(|v| v.is_array()) {
        put("changes", value.clone());
    }
    if let Some(value) = object("writer") {
        put("writer", value);
    }
    if let Some(value) = boolean("allowReservedAttributes") {
        put("allowReservedAttributes", value);
    }
    if let Some(value) = text("encryptionPublicKey") {
        put("encryptionPublicKey", value);
    }
    if let Some(hook) = object("startHook") {
        let mut start = Vec::new();
        if let Some(token) = field(&hook, "token") {
            start.push((Value::Text("token".into()), token.clone()));
        }
        if let Some(until) = field(&hook, "tokenRetentionUntil").and_then(millis) {
            start.push((Value::Text("tokenRetentionUntil".into()), date(until)));
        }
        if let Some(metadata) = field(&hook, "metadata").filter(|v| v.is_bytes()) {
            start.push((Value::Text("metadata".into()), metadata.clone()));
        }
        put("startHook", Value::Map(start));
    }
    for name in ["ttfs", "stso"] {
        if let Some(value) = number(name) {
            put(name, value);
        }
    }
    for name in ["stepCount", "eventCount"] {
        if let Some(value) = field(data, name).and_then(Value::as_integer)
            && i128::from(value) > 0
        {
            put(name, Value::Integer(value));
        }
    }
    for name in ["rsfs", "finalSchedulingReplay"] {
        if let Some(value) = number(name) {
            put(name, value);
        }
    }
    if let Some(value) = field(data, "optimizations").filter(|v| v.is_array()) {
        put("optimizations", value.clone());
    }
    if let Some(value) = boolean("inline") {
        put("inline", value);
    }
    if let Some(value) = text("creatorMessageId") {
        put("creatorMessageId", value);
    }
    match event_type {
        EventType::RateCreated => {
            copy(data, "key", "rateKey", put);
            copy(data, "limit", "rateLimit", put);
            copy(data, "periodMs", "ratePeriodMs", put);
            if let Some(value) = number("burst") {
                put("rateBurst", value);
            }
            if field(data, "allowReservedKey") == Some(&Value::Bool(true)) {
                put("rateAllowReservedKey", Value::Bool(true));
            }
            if let Some(value) = time("expiresAt") {
                put("rateExpiresAt", value);
            }
        }
        EventType::RateAcquired => copy(data, "createdSlot", "rateCreatedSlot", put),
        EventType::LockCreated => {
            copy(data, "key", "lockKey", put);
            copy(data, "concurrency", "lockConcurrency", put);
            copy(data, "leaseTtlMs", "lockLeaseTtlMs", put);
            ticks(data, put);
            if field(data, "allowReservedKey") == Some(&Value::Bool(true)) {
                put("lockAllowReservedKey", Value::Bool(true));
            }
        }
        EventType::LockAcquired => {
            if field(data, "createdSlot").is_some_and(Value::is_integer) {
                copy(data, "createdSlot", "lockCreatedSlot", put);
                ticks(data, put);
            }
        }
        EventType::LockReleased => {
            copy(data, "fencingToken", "lockFencingToken", put);
            copy(data, "acquiredSlot", "lockAcquiredSlot", put);
        }
        _ => {}
    }
}

fn copy(data: &Value, from: &str, to: &str, put: &mut impl FnMut(&str, Value)) {
    if let Some(value) = field(data, from) {
        put(to, value.clone());
    }
}

fn ticks(data: &Value, put: &mut impl FnMut(&str, Value)) {
    if field(data, "lockTicks") == Some(&Value::Bool(true)) {
        put("lockTicks", Value::Bool(true));
    }
}

fn millis(value: &Value) -> Option<i64> {
    value.as_integer().and_then(|n| i64::try_from(n).ok())
}
