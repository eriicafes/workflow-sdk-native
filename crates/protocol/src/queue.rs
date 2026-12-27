//! Queue messages.
//!
//! Every unit of work is a queued message delivered at least once. An
//! orchestrator message replays a run's workflow; a step message runs one
//! attempt of one step. Whether a delivery may do anything is decided from the
//! event log, so duplicate and stale deliveries are safe.

use std::fmt;

use crate::cbor::{self, Decode, Reader};
use serde::de::{DeserializeSeed, IntoDeserializer, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use std::collections::BTreeMap;

use crate::entities::StartHook;
use crate::event::{JsonValue, RunCreatedData};
use crate::ids::{EventId, HookId, RunId, StepId};
use crate::payload::Payload;
use crate::tagged::{Buffered, Entries, FIRST};
use crate::time::Timestamp;

/// The prefix of a workflow's queue outside any queue namespace.
pub const WORKFLOW_QUEUE_PREFIX: &str = "__wkf_workflow_";

/// The workflow part of the lock tick queue's name.
pub const LOCK_TICK_QUEUE_ID: &str = "$lock-ticks";

/// `queue.queue`'s input: a message and the queue to send it to.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct QueueInput {
    /// The queue: the workflow's, or the lock tick queue.
    pub queue_name: String,
    /// The message.
    pub message: QueuePayload,
    /// What the queue keeps outside the message.
    #[serde(default, skip_serializing_if = "QueueOptions::is_empty")]
    pub opts: QueueOptions,
}

/// `queue.queueBatch`'s input: messages for one queue.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct QueueBatchInput {
    /// The queue.
    pub queue_name: String,
    /// The messages, in order.
    pub items: Vec<QueueBatchItem>,
}

/// One message of a [`QueueBatchInput`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct QueueBatchItem {
    /// The message.
    pub message: QueuePayload,
    /// What the queue keeps outside it.
    #[serde(default, skip_serializing_if = "QueueOptions::is_empty")]
    pub opts: QueueOptions,
}

/// A queued message: a run's, a health check or a lock tick.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum QueuePayload {
    /// A health check probe.
    HealthCheck(HealthCheckPayload),
    /// A lock tick, which belongs to no run.
    LockTick(LockTickPayload),
    /// A run's orchestrator or step message.
    Invoke(Box<WorkflowInvokePayload>),
}

impl<'de> Deserialize<'de> for QueuePayload {
    /// A health check and a lock tick have a field of their own, which tells
    /// them from a run's message. A format that doesn't give it first has
    /// the message buffered.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_struct(FIRST, &[HEALTH_CHECK, LOCK_TICK], PayloadVisitor::<true>)
    }
}

impl Decode for QueuePayload {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, cbor::Error> {
        Ok(match reader.first(&[HEALTH_CHECK, LOCK_TICK])? {
            Some(0) => QueuePayload::HealthCheck(Decode::decode(reader)?),
            Some(_) => QueuePayload::LockTick(Decode::decode(reader)?),
            None => QueuePayload::Invoke(Decode::decode(reader)?),
        })
    }
}

const HEALTH_CHECK: &str = "__healthCheck";
const LOCK_TICK: &str = "__lockTick";

/// Reads a queued message by its first field, buffering it to find the field
/// if `BUFFER`.
struct PayloadVisitor<const BUFFER: bool>;

impl<'de, const BUFFER: bool> Visitor<'de> for PayloadVisitor<BUFFER> {
    type Value = QueuePayload;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a queued message")
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(self, map: D) -> Result<QueuePayload, D::Error> {
        map.deserialize_map(PayloadVisitor::<false>)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<QueuePayload, A::Error> {
        if BUFFER {
            let message = Buffered::deserialize(Entries(map))?;
            return if message.has(HEALTH_CHECK) {
                message.read().map(QueuePayload::HealthCheck)
            } else if message.has(LOCK_TICK) {
                message.read().map(QueuePayload::LockTick)
            } else {
                message.read().map(QueuePayload::Invoke)
            };
        }
        let first: Option<String> = map.next_key()?;
        let message = |first| Entries(Started { first, map });
        match first.as_deref() {
            Some(HEALTH_CHECK) => {
                HealthCheckPayload::deserialize(message(first)).map(QueuePayload::HealthCheck)
            }
            Some(LOCK_TICK) => {
                LockTickPayload::deserialize(message(first)).map(QueuePayload::LockTick)
            }
            _ => Box::deserialize(message(first)).map(QueuePayload::Invoke),
        }
    }
}

/// A map whose first key was read already.
struct Started<A> {
    first: Option<String>,
    map: A,
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for Started<A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, A::Error> {
        match self.first.take() {
            Some(key) => seed.deserialize(key.into_deserializer()).map(Some),
            None => self.map.next_key_seed(seed),
        }
    }

    fn next_value_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<T::Value, A::Error> {
        self.map.next_value_seed(seed)
    }

    fn size_hint(&self) -> Option<usize> {
        self.map.size_hint()
    }
}

impl Default for QueuePayload {
    fn default() -> Self {
        QueuePayload::Invoke(Box::default())
    }
}

impl QueuePayload {
    /// The run's message, when it is one.
    pub fn invoke(&self) -> Option<&WorkflowInvokePayload> {
        match self {
            QueuePayload::Invoke(message) => Some(message),
            _ => None,
        }
    }
}

/// What the queue keeps outside a message.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct QueueOptions {
    /// The deployment the message is addressed to.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub deployment_id: String,
    /// Sends with one key, while the first message with it exists, store
    /// one message.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub idempotency_key: String,
    /// How long to wait before delivering the message, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_seconds: Option<f64>,
    /// How long the message may live, redeliveries included, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_seconds: Option<f64>,
    /// The spec version of the message's run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec_version: Option<u32>,
}

impl QueueOptions {
    fn is_empty(&self) -> bool {
        *self == QueueOptions::default()
    }
}

/// What a queue handler is told about the message it is handed: its `meta`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct QueueMeta {
    /// The queue the message was sent to.
    pub queue_name: String,
    /// The message's ID, the same on every delivery of it.
    pub message_id: String,
    /// The 1-based number of this delivery, not counting handoffs; zero when
    /// the World does not count.
    #[serde(default)]
    pub attempt: u32,
    /// The 1-based number of this delivery, counting handoffs; zero when the
    /// World does not count.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub delivery_count: u32,
    /// When the message was queued, when the queue reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<Timestamp>,
    /// The deployment the message was addressed to, when the sender named
    /// one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub deployment_id: String,
    /// The platform's ID of the request that delivers the message, when it
    /// has one, as the SDK's queue metadata `requestId`: the orchestrator's
    /// logs carry it where the SDK's do.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// When the function invocation that handles the message began, when
    /// the World reports it: every coalesced re-run of a delivery reports
    /// the same time, so its inline window counts from it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_started_at: Option<Timestamp>,
}

/// What a queue handler answers: empty to acknowledge the message, or
/// `timeoutSeconds` to have it delivered again after that many seconds.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct QueueHandlerResult {
    /// Seconds until the message is delivered again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<f64>,
}

/// A run's orchestrator or step message.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorkflowInvokePayload {
    /// The run the message belongs to.
    pub run_id: RunId,
    /// The spec version of the message's run.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub run_spec_version: u32,
    /// Marks an orchestrator a World queued after it lost the messages it held.
    #[serde(default, skip_serializing_if = "is_false")]
    pub recovery: bool,
    /// The trace context the message was sent in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_carrier: Option<BTreeMap<String, String>>,
    /// The `hook_received` a resume committed before it sent this wake. A
    /// hint only: absent from other messages.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_event_id: Option<EventId>,
    /// When the resume that sent this wake started and queued it, which
    /// measures its time to resume.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_resume_timing: Option<HookResumeTiming>,
    /// The recovery deliveries queued after this message's replay diverged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_divergence: Option<ReplayDivergence>,
    /// Re-routes of this message to its run's deployment so far.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub deployment_mismatch_retry_count: u32,
    /// Marks a timer message of a wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_continuation: Option<WaitContinuation>,
    /// Waits an orchestrator that wakes the run completes first, due or not.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub complete_waits: Vec<String>,
    /// The step a step message runs; `None` makes it an orchestrator message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_id: Option<StepId>,
    /// The step's registered name, on a step message.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub step_name: String,
    /// The attempt a step message is queued for, when above 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_attempt: Option<u32>,
    /// Marks a step message sent again by an orchestrator that could not tell
    /// whether the first was sent; its delivery reads the log before it runs.
    #[serde(default, skip_serializing_if = "is_false")]
    pub step_resent: bool,
    /// The `step_created` event of a step message's step, which its
    /// delivery reads the input from when the message does not carry it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_created_event_id: Option<EventId>,
    /// When the step was created, on its first attempt's message.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::time::number"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Option<crate::time::UnixMillis>"))]
    pub step_created_at: Option<Timestamp>,
    /// The run's creation data, on the run's first orchestrator message only.
    /// When the run's `run_created` never landed, the orchestrator creates
    /// the run from it with its `run_started`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_input: Option<RunInput>,
    /// A resume of a hook carried on an orchestrator message, as older
    /// producers send it: the orchestrator appends its `hook_received` when the
    /// log lacks it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_input: Option<HookResumeInput>,
    /// The step's input, on a step message of a run whose spec carries it
    /// when it fits [`MAX_STEP_MESSAGE_INPUT_BYTES`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_input: Option<StepDispatchInput>,
    /// The run's immutable identity, on a step message, so its delivery
    /// starts the step without reading the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_context: Option<RunDispatchContext>,
}

/// When a resume of a hook started and queued its run's wake, as the
/// Workflow SDK's `resumeHook` reports them, and, on the first step message
/// of the delivery the wake resumed, when that delivery started, replayed
/// and reached the step, as the SDK's `resumeTimingForMessage` forwards
/// them to the step's delivery.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookResumeTiming {
    /// When the resume started.
    #[serde(with = "crate::time::required_number")]
    #[cfg_attr(feature = "schema", schemars(with = "crate::time::UnixMillis"))]
    pub resume_requested_at_ms: Timestamp,
    /// When the resume asked its queue to send the wake.
    #[serde(with = "crate::time::required_number")]
    #[cfg_attr(feature = "schema", schemars(with = "crate::time::UnixMillis"))]
    pub queue_publish_requested_at_ms: Timestamp,
    /// The resume's dispatch: `sequential`, the hook_received written
    /// before the wake is sent.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub strategy: String,
    /// When the delivery the wake resumed started.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::time::number"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Option<crate::time::UnixMillis>"))]
    pub consumer_started_at_ms: Option<Timestamp>,
    /// When that delivery first began to replay the workflow.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::time::number"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Option<crate::time::UnixMillis>"))]
    pub replay_started_at_ms: Option<Timestamp>,
    /// When its replay first reached a step to run.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::time::number"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Option<crate::time::UnixMillis>"))]
    pub next_step_encountered_at_ms: Option<Timestamp>,
    /// How that delivery had the run in hand: `run_started` when it wrote
    /// the run's start, `event_load` when it read the run's log.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub setup_source: String,
}

/// The recovery deliveries queued after a message's replay diverged.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ReplayDivergence {
    /// The event the replay diverged at; empty when the sender did not name
    /// it.
    #[serde(default)]
    pub event_id: String,
    /// How many recovery deliveries were queued.
    pub count: u32,
}

/// A health check probe: the delivery answers it on the stream
/// [`HealthCheckPayload::stream_name`] of the run
/// [`HealthCheckPayload::stream_run_id`].
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HealthCheckPayload {
    /// Marks the message a health check.
    #[serde(rename = "__healthCheck")]
    pub health_check: Marker,
    /// Names the probe.
    pub correlation_id: String,
    /// The run the prober is about to create, whose public key the answer
    /// carries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_run_id: Option<String>,
    /// The Workflow SDK's earlier name of `probe_run_id`, which callers
    /// released before its rename send.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
}

impl HealthCheckPayload {
    /// The run the prober is about to create: `probe_run_id`, or else
    /// `run_id`, as the Workflow SDK reads them.
    pub fn probe(&self) -> Option<&str> {
        self.probe_run_id.as_deref().or(self.run_id.as_deref())
    }

    /// The run the answer's stream belongs to.
    pub fn stream_run_id(&self) -> String {
        format!("wrun_hc_{}", self.correlation_id)
    }

    /// The stream the answer is written to.
    pub fn stream_name(&self) -> String {
        format!("__health_check__{}", self.correlation_id)
    }
}

/// A message that runs one of the World's lock ticks, sent on the lock tick
/// queue. It belongs to no run.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockTickPayload {
    /// Marks the message a lock tick.
    #[serde(rename = "__lockTick")]
    pub lock_tick: Marker,
    /// The tick, as the World named it.
    pub id: String,
    /// The deployment the tick runs on; empty when its World has none.
    #[serde(default)]
    pub deployment_id: String,
}

/// The `true` that marks a health check or lock tick message.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Marker;

impl Serialize for Marker {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bool(true)
    }
}

impl<'de> Deserialize<'de> for Marker {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if bool::deserialize(deserializer)? {
            Ok(Marker)
        } else {
            Err(serde::de::Error::custom("a marker must be true"))
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for Marker {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Marker".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({"const": true})
    }
}

/// The queue prefix of the namespace `namespace`: `__wkf_workflow_`
/// without one, `__<namespace>_wkf_workflow_` with one.
pub fn workflow_queue_prefix(namespace: &str) -> String {
    if namespace.is_empty() {
        WORKFLOW_QUEUE_PREFIX.to_owned()
    } else {
        format!("__{namespace}_wkf_workflow_")
    }
}

/// The queue of a workflow's messages under the queue prefix `prefix`,
/// such as [`WORKFLOW_QUEUE_PREFIX`].
pub fn workflow_queue_name(prefix: &str, workflow_name: &str) -> String {
    format!("{prefix}{workflow_name}")
}

/// The prefix of a flow queue's name, through `wkf_workflow_`, or `None`
/// for a name that is not a flow queue's.
pub fn queue_prefix(queue_name: &str) -> Option<&str> {
    const KIND: &str = "wkf_workflow_";
    let rest = queue_name.strip_prefix("__")?;
    if rest.starts_with(KIND) {
        return Some(&queue_name[..2 + KIND.len()]);
    }
    let (namespace, after) = rest.split_once('_')?;
    let mut chars = namespace.chars();
    let valid = chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    (valid && after.starts_with(KIND)).then(|| &queue_name[..2 + namespace.len() + 1 + KIND.len()])
}

/// The workflow of a flow queue's name, or `None` for a name that is not a
/// flow queue's or is the lock tick queue.
pub fn queue_workflow_name(queue_name: &str) -> Option<&str> {
    let name = &queue_name[queue_prefix(queue_name)?.len()..];
    (!name.is_empty() && name != LOCK_TICK_QUEUE_ID).then_some(name)
}

/// The lock tick queue under the prefix of the flow queue `queue_name`.
pub fn lock_tick_queue_name(queue_name: &str) -> String {
    workflow_queue_name(
        queue_prefix(queue_name).unwrap_or(WORKFLOW_QUEUE_PREFIX),
        LOCK_TICK_QUEUE_ID,
    )
}

/// A run's creation data, carried on its first orchestrator message.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunInput {
    /// The run's argument list, `[input]`, as a payload.
    pub input: Payload,
    /// The deployment the run is pinned to; empty leaves it unpinned.
    #[serde(default)]
    pub deployment_id: String,
    /// The workflow the run executes.
    pub workflow_name: String,
    /// The run's spec version.
    pub spec_version: u32,
    /// Plain-text metadata about how the run was started.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub execution_context: BTreeMap<String, JsonValue>,
    /// The run's initial attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, String>,
    /// Permits attribute keys with the reserved `$` prefix.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_reserved_attributes: bool,
    /// The run's public key in base64, when its payloads are encrypted.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub encryption_public_key: String,
    /// The run's start hook, created with the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_hook: Option<StartHook>,
    /// The environment the creating client's writes are attributed to, when
    /// its World has one.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub environment: String,
}

impl RunInput {
    /// The creation data a resilient `run_started` carries.
    pub fn creation_data(&self) -> RunCreatedData {
        RunCreatedData {
            workflow_name: self.workflow_name.clone(),
            input: self.input.clone(),
            attributes: self.attributes.clone(),
            deployment_id: self.deployment_id.clone(),
            encryption_public_key: self.encryption_public_key.clone(),
            execution_context: self.execution_context.clone(),
            start_hook: self.start_hook.clone(),
            allow_reserved_attributes: self.allow_reserved_attributes,
        }
    }
}

/// The most input bytes a step message carries.
pub const MAX_STEP_MESSAGE_INPUT_BYTES: usize = 128 * 1024;

/// The run spec version from which step messages carry their input.
pub const SPEC_VERSION_SUPPORTS_CBOR_QUEUE_TRANSPORT: u32 = 3;

/// A step's input carried on its message.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepDispatchInput {
    /// The step's argument list, as its `step_created` holds it.
    pub input: Payload,
}

/// The immutable identity of a step message's run.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunDispatchContext {
    /// The run's deployment.
    pub deployment_id: String,
    /// The run's spec version.
    pub spec_version: u32,
    /// When an orchestrator first started the run, when the sender knew it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::time::number"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Option<crate::time::UnixMillis>"))]
    pub started_at: Option<Timestamp>,
    /// The first run of the run's lineage: its `$rootRunId` attribute, or
    /// the run itself. Empty when the sender named none, which the SDK's
    /// schema allows.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub root_run_id: String,
}

/// Marks a timer message of a wait. A wait due further ahead than the
/// queue's maximum delay is reached in hops.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct WaitContinuation {
    /// The wait's correlation ID.
    pub correlation_id: String,
    /// The timer's attempt.
    #[serde(default)]
    pub attempt: u32,
    /// When the wait is due, on an intermediate hop.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::time::number"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Option<crate::time::UnixMillis>"))]
    pub resume_at_ms: Option<Timestamp>,
    /// When this hop is due, before the wait is.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::time::number"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Option<crate::time::UnixMillis>"))]
    pub hop_at_ms: Option<Timestamp>,
}

/// A resume of a hook carried on an orchestrator message.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookResumeInput {
    /// Names the resume, so its `hook_received` is written once. A ULID,
    /// whose time is when the resume happened.
    pub resume_id: String,
    /// The hook resumed.
    pub hook_id: HookId,
    /// The hook's token.
    pub token: String,
    /// The resume's payload, as the resume wrote it.
    pub payload: Payload,
    /// The hex SHA-256 of the payload, as the resume computed it.
    pub payload_digest: String,
    /// The deployment of the hook's run, when the resume knew it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment_id: Option<String>,
}

/// The result of queueing one message.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct QueueResult {
    /// The stored message's ID, when the queue named it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message_id: String,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}
