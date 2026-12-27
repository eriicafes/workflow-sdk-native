//! Runs, steps, hooks and waits: views a World derives from the event log.

use std::collections::BTreeMap;

use crate::cbor::Decode;
use serde::{Deserialize, Serialize};

use crate::event::JsonValue;
use crate::ids::{HookId, RunId, StepId};
use crate::payload::Payload;
use crate::status::{Status, WaitStatus};
use crate::time::Timestamp;

/// The view of a run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Run {
    /// The run's ID.
    pub run_id: RunId,
    /// The workflow the run executes.
    pub workflow_name: String,
    /// The run's status.
    pub status: Status,
    /// The run's argument list, from run_created, unless data was not
    /// resolved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Payload>,
    /// The run's output, from run_completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Payload>,
    /// The run's error, from run_failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Payload>,
    /// Classifies a failure the runtime caused.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error_code: String,
    /// The run's attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, String>,
    /// The deployment the run is pinned to.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub deployment_id: String,
    /// The run's public key in base64, when its payloads are encrypted.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub encryption_public_key: String,
    /// The spec version the run was created with.
    pub spec_version: u32,
    /// When the run was created.
    pub created_at: Timestamp,
    /// When the run last changed.
    pub updated_at: Timestamp,
    /// When an orchestrator first started the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Timestamp>,
    /// When the run reached a terminal status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<Timestamp>,
    /// Plain-text metadata about how the run was started.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub execution_context: BTreeMap<String, JsonValue>,
    /// When the run's data was deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expired_at: Option<Timestamp>,
    /// The run's start hook, without its metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_hook: Option<StartHook>,
}

/// The view of a step.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Step {
    /// The step's run.
    pub run_id: RunId,
    /// The step's ID.
    pub step_id: StepId,
    /// The step's registered name.
    pub step_name: String,
    /// The step's status.
    pub status: Status,
    /// The step's argument list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Payload>,
    /// The step's output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Payload>,
    /// The step's last error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Payload>,
    /// The number of attempts started.
    pub attempt: u32,
    /// The spec version of the step's creation.
    pub spec_version: u32,
    /// When the step was created.
    pub created_at: Timestamp,
    /// When the step last changed.
    pub updated_at: Timestamp,
    /// When the step's first attempt started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Timestamp>,
    /// When the step finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<Timestamp>,
    /// When the step's next attempt may start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<Timestamp>,
}

/// The view of a hook. A hook exists from its hook_created until its
/// hook_disposed, a forced claim of its token, or the end of its run once its
/// token retention ends.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Hook {
    /// The hook's run.
    pub run_id: RunId,
    /// The hook's ID.
    pub hook_id: HookId,
    /// The token that resumes the hook.
    pub token: String,
    /// What a resume needs to address the hook's run without reading it.
    /// A World that answers without it leaves it empty, without the
    /// workflow name it always has, and a resume then reads the hook's run.
    #[serde(default)]
    pub resume_context: HookResumeContext,
    /// The hook's metadata payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Payload>,
    /// Reports that HTTP requests to the hook's URL resume it.
    #[serde(default)]
    pub is_webhook: bool,
    /// Reports that the framework created the hook for its own use.
    #[serde(default)]
    pub is_system: bool,
    /// The earliest time cleanup of a finished run may release the token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_retention_until: Option<Timestamp>,
    /// The hook a forced claim took the token from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_from: Option<HookForceClaim>,
    /// What the World attests of resumes on this read: present when it
    /// deduplicates them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_capabilities: Option<HookResumeCapabilities>,
    /// The spec version of the hook's creation.
    pub spec_version: u32,
    /// When the hook was created.
    pub created_at: Timestamp,
}

/// What a World attests of resumes on one read of a hook.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookResumeCapabilities {
    /// The version of the resume deduplication the World enforces: a
    /// write naming a resume ID records its payload once from version 1.
    pub hook_resume_dedup_version: u32,
}

/// What a resume needs to address a hook's run without reading it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookResumeContext {
    /// The run's deployment.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub deployment_id: String,
    /// The run's workflow.
    pub workflow_name: String,
    /// The run's public key in base64, which payloads sent to the hook are
    /// sealed to; empty when the run is not encrypted.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub encryption_public_key: String,
    /// The spec version of the run.
    pub run_spec_version: u32,
    /// The `workflowCoreVersion` the run's execution context records.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workflow_core_version: String,
    /// The `nodeVersion` the run's execution context records.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub node_version: String,
    /// The trace context the run was started in, the `traceCarrier` its
    /// execution context records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_carrier: Option<BTreeMap<String, String>>,
}

/// The view of a wait.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Wait {
    /// The run's ID and the wait's correlation ID joined by a hyphen.
    pub wait_id: String,
    /// The wait's run.
    pub run_id: RunId,
    /// The wait's status.
    pub status: WaitStatus,
    /// When the wait is due.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_at: Option<Timestamp>,
    /// When the wait completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<Timestamp>,
    /// When the wait was created.
    pub created_at: Timestamp,
    /// When the wait last changed.
    pub updated_at: Timestamp,
    /// The spec version of the wait's creation.
    pub spec_version: u32,
}

/// A hook created with its run, which claims its token in the same write.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StartHook {
    /// The token the hook claims.
    pub token: String,
    /// The hook's ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_id: Option<HookId>,
    /// Reserves the token until this time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_retention_until: Option<Timestamp>,
    /// The hook's metadata payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Payload>,
}

/// The hook on one side of a forced claim of a token.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookForceClaim {
    /// The hook's run.
    pub run_id: RunId,
    /// The hook.
    pub hook_id: HookId,
    /// The run's workflow, so the claimant wakes it without reading it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workflow_name: String,
    /// The run's deployment.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub deployment_id: String,
    /// The run's spec version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_spec_version: Option<u32>,
}

/// One change to a run's attributes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AttributeChange {
    /// The attribute's key.
    pub key: String,
    /// The new value; `None` deletes the attribute.
    #[serde(default)]
    pub value: Option<String>,
}

/// What set run attributes: the workflow, or one attempt of a step.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AttributeWriter {
    /// `workflow` or `step`.
    #[serde(rename = "type")]
    pub kind: String,
    /// The step, for a step's write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_id: Option<StepId>,
    /// The step's attempt, for a step's write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
}
