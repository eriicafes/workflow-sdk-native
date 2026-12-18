//! Queue messages.
//!
//! Every unit of work is a queued message delivered at least once. An
//! orchestrator message replays a run's workflow; a step message runs one
//! attempt of one step. Whether a delivery may do anything is decided from the
//! event log, so duplicate and stale deliveries are safe.

use serde::{Deserialize, Serialize};

use std::collections::BTreeMap;

use crate::entities::StartHook;
use crate::event::{JsonValue, RunCreatedData};
use crate::ids::{EventId, HookId, RunId, StepId};
use crate::payload::Payload;
use crate::time::{Millis, Timestamp};

/// A message to queue, and a delivery of one.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct QueueMessage {
    /// The run the message belongs to.
    pub run_id: RunId,
    /// The workflow of the run, so a World can route its messages.
    pub workflow_name: String,
    /// The queue to use; empty selects the World's default.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub queue_name: String,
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
    /// When the step was created, on its first attempt's message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_created_at: Option<Timestamp>,
    /// The `step_created` event of a step message's step, which its
    /// delivery reads the input from when the message does not carry it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_created_event_id: Option<EventId>,
    /// The step's input, on a step message of a run whose spec carries it
    /// when it fits [`MAX_STEP_MESSAGE_INPUT_BYTES`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_input: Option<StepDispatchInput>,
    /// The run's immutable identity, on a step message, so its delivery
    /// starts the step without reading the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_context: Option<RunDispatchContext>,
    /// The earliest time the message may be delivered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_before: Option<Timestamp>,
    /// Identifies retries of the same send to Worlds that deduplicate.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub idempotency_key: String,
    /// The deployment the message is addressed to.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub deployment_id: String,
    /// Re-routes of this message to its run's deployment so far.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub deployment_mismatch_retry_count: u32,
    /// Recovery deliveries queued after this message's replay diverged.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub replay_divergence_count: u32,
    /// The spec version of the message's run.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub run_spec_version: u32,
    /// Waits an orchestrator that wakes the run completes first, due or not.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub complete_waits: Vec<String>,
    /// Marks an orchestrator a World queued after it lost the messages it held.
    #[serde(default, skip_serializing_if = "is_false")]
    pub recovery: bool,
    /// Marks a timer message of a wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_continuation: Option<WaitContinuation>,
    /// A resume of a hook carried on an orchestrator message, as older
    /// producers send it: the orchestrator appends its `hook_received` when the
    /// log lacks it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_input: Option<HookResumeInput>,
    /// The run's creation data, on the run's first orchestrator message only:
    /// when the run's `run_created` never landed, the orchestrator creates
    /// the run from it with its `run_started` (resilient start). A message
    /// that continues a run never carries it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_input: Option<RunInput>,
    /// How long the message may live, redeliveries included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<Millis>,
    /// The trace context the message was sent in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_carrier: Option<std::collections::BTreeMap<String, String>>,
    /// Facts about this delivery, which the World sets when it delivers the
    /// message and ignores when it queues one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryInfo>,
}

/// A run's creation data, carried on its first orchestrator message.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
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
    /// its World has one. A delivery in another environment (its
    /// `DeliveryStart::environment`) acknowledges the message without
    /// running it, rather than create a second copy of the run there.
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
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepDispatchInput {
    /// The step's argument list, as its `step_created` holds it.
    pub input: Payload,
}

/// The immutable identity of a step message's run.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunDispatchContext {
    /// The run's deployment.
    pub deployment_id: String,
    /// The run's spec version.
    pub spec_version: u32,
    /// When an orchestrator first started the run, when the sender knew it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Timestamp>,
    /// The first run of the run's lineage: its `$rootRunId` attribute, or
    /// the run itself.
    pub root_run_id: String,
}

/// Facts about one delivery of a message.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct DeliveryInfo {
    /// The queued message's ID, the same on every delivery of it.
    pub message_id: String,
    /// The 1-based number of this delivery, not counting handoffs; zero when
    /// the World does not count.
    #[serde(default)]
    pub attempt: u32,
    /// The 1-based number of this delivery, counting handoffs; zero when the
    /// World does not count.
    #[serde(default)]
    pub delivery_count: u32,
    /// When the message was queued, when the queue reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<Timestamp>,
}

/// Marks a timer message of a wait. A wait due further ahead than the
/// queue's maximum delay is reached in hops.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct WaitContinuation {
    /// The wait's correlation ID.
    pub correlation_id: String,
    /// The timer's attempt.
    #[serde(default)]
    pub attempt: u32,
    /// When the wait is due.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_at: Option<Timestamp>,
    /// When this hop is due, before the wait is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop_at: Option<Timestamp>,
}

/// A resume of a hook carried on an orchestrator message.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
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
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct QueueResult {
    /// The stored message's ID, when the queue named it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message_id: String,
}

/// A lock tick message: run the World's tick `id` on the deployment
/// `deploymentId`. It belongs to no run: the host queues it on its lock tick
/// queue (the Workflow SDK's `getLockTickQueueName`) and delivers it with
/// `DeliveryStart.lockTick`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockTickMessage {
    /// The tick, as the World named it.
    pub id: String,
    /// The deployment the tick runs on.
    pub deployment_id: String,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}
