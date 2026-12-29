//! The World calls tools and clients make, and their results.
//!
//! The core never asks for these: a delivery reads and writes a run through
//! [`crate::world::WorldCall`] alone. Tools that inspect runs, such as the
//! Workflow SDK's CLI and web UI, and servers that expose a World to them
//! make the calls here. Each variant's method name is the World RPC method
//! it maps to, and each follows the Workflow SDK's World method of the same
//! name: its filters, defaults, sort orders, cursors and errors.
//!
//! A World that does not serve a call answers it with
//! [`WorldErrorCode::Unimplemented`](crate::world::WorldErrorCode::Unimplemented).
//! [`Features`](crate::world::Features) names the optional calls a World
//! serves.

use std::collections::BTreeMap;

use crate::cbor::Decode;
use serde::{Deserialize, Serialize};

use crate::entities::{AttributeChange, Hook, Run, Step};
use crate::event::{Event, EventKind, EventType};
use crate::ids::{CorrelationId, EventId, HookId, RunId, StepId};
use crate::payload::Payload;
use crate::status::{Status, WaitStatus};
use crate::time::{Millis, Timestamp};

/// A World call a tool or client makes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "method", content = "input")]
pub enum ClientCall {
    /// Lists runs, newest first unless the pagination says otherwise.
    #[serde(rename = "runs.list")]
    RunsList(RunsListInput),
    /// Changes a run's attributes outside its workflow. Feature
    /// `setAttributes`.
    #[serde(rename = "runs.setAttributes")]
    RunsSetAttributes(RunsSetAttributesInput),
    /// Deletes the payloads of finished runs. Feature `deleteData`.
    #[serde(rename = "runs.deleteDataMany")]
    RunsDeleteDataMany(RunsDeleteDataManyInput),
    /// Reads a step.
    #[serde(rename = "steps.get")]
    StepsGet(StepsGetInput),
    /// Lists a run's steps.
    #[serde(rename = "steps.list")]
    StepsList(StepsListInput),
    /// Lists the events of one step, hook or wait of a run.
    #[serde(rename = "events.listByCorrelationId")]
    EventsListByCorrelationId(EventsListByCorrelationIdInput),
    /// Reads a hook.
    #[serde(rename = "hooks.get")]
    HooksGet(HooksGetInput),
    /// Lists hooks, of every run or of one.
    #[serde(rename = "hooks.list")]
    HooksList(HooksListInput),
    /// Closes a run's stream: readers see it done once they have its chunks.
    #[serde(rename = "streams.close")]
    StreamsClose(StreamsCloseInput),
    /// Reads a page of a stream's chunks.
    #[serde(rename = "streams.getChunks")]
    StreamsGetChunks(StreamsGetChunksInput),
    /// Reads a stream's last index and whether it is closed.
    #[serde(rename = "streams.getInfo")]
    StreamsGetInfo(StreamsGetInfoInput),
    /// Lists the names of a run's streams.
    #[serde(rename = "streams.list")]
    StreamsList(StreamsListInput),
    /// Reads a run's metadata. Feature `analytics`.
    #[serde(rename = "analytics.runs.get")]
    AnalyticsRunsGet(AnalyticsRunsGetInput),
    /// Lists runs' metadata, newest first. Feature `analytics`.
    #[serde(rename = "analytics.runs.list")]
    AnalyticsRunsList(AnalyticsRunsListInput),
    /// Lists the attribute keys runs carry. Feature `analytics`.
    #[serde(rename = "analytics.attributes.list")]
    AnalyticsAttributesList(AnalyticsAttributesListInput),
    /// Reads a step's metadata. Feature `analytics`.
    #[serde(rename = "analytics.steps.get")]
    AnalyticsStepsGet(AnalyticsStepsGetInput),
    /// Lists a run's steps' metadata. Feature `analytics`.
    #[serde(rename = "analytics.steps.list")]
    AnalyticsStepsList(AnalyticsStepsListInput),
    /// Reads an event's metadata. Feature `analytics`.
    #[serde(rename = "analytics.events.get")]
    AnalyticsEventsGet(AnalyticsEventsGetInput),
    /// Reads the metadata of several events of a run, in the order asked.
    /// Feature `analytics`.
    #[serde(rename = "analytics.events.getMany")]
    AnalyticsEventsGetMany(AnalyticsEventsGetManyInput),
    /// Lists a run's events' metadata. Feature `analytics`.
    #[serde(rename = "analytics.events.list")]
    AnalyticsEventsList(AnalyticsEventsListInput),
    /// Lists the metadata of the events of one step, hook or wait of a run.
    /// Feature `analytics`.
    #[serde(rename = "analytics.events.listByCorrelationId")]
    AnalyticsEventsListByCorrelationId(AnalyticsEventsListByCorrelationIdInput),
    /// Reads a hook's metadata. Feature `analytics`.
    #[serde(rename = "analytics.hooks.get")]
    AnalyticsHooksGet(AnalyticsHooksGetInput),
    /// Lists a run's hooks' metadata. Feature `analytics`.
    #[serde(rename = "analytics.hooks.list")]
    AnalyticsHooksList(AnalyticsHooksListInput),
    /// Reads a wait's metadata. Feature `analytics`.
    #[serde(rename = "analytics.waits.get")]
    AnalyticsWaitsGet(AnalyticsWaitsGetInput),
    /// Lists a run's waits' metadata. Feature `analytics`.
    #[serde(rename = "analytics.waits.list")]
    AnalyticsWaitsList(AnalyticsWaitsListInput),
}

impl ClientCall {
    /// Returns the call's World RPC method name.
    pub fn method(&self) -> &'static str {
        match self {
            Self::RunsList(_) => "runs.list",
            Self::RunsSetAttributes(_) => "runs.setAttributes",
            Self::RunsDeleteDataMany(_) => "runs.deleteDataMany",
            Self::StepsGet(_) => "steps.get",
            Self::StepsList(_) => "steps.list",
            Self::EventsListByCorrelationId(_) => "events.listByCorrelationId",
            Self::HooksGet(_) => "hooks.get",
            Self::HooksList(_) => "hooks.list",
            Self::StreamsClose(_) => "streams.close",
            Self::StreamsGetChunks(_) => "streams.getChunks",
            Self::StreamsGetInfo(_) => "streams.getInfo",
            Self::StreamsList(_) => "streams.list",
            Self::AnalyticsRunsGet(_) => "analytics.runs.get",
            Self::AnalyticsRunsList(_) => "analytics.runs.list",
            Self::AnalyticsAttributesList(_) => "analytics.attributes.list",
            Self::AnalyticsStepsGet(_) => "analytics.steps.get",
            Self::AnalyticsStepsList(_) => "analytics.steps.list",
            Self::AnalyticsEventsGet(_) => "analytics.events.get",
            Self::AnalyticsEventsGetMany(_) => "analytics.events.getMany",
            Self::AnalyticsEventsList(_) => "analytics.events.list",
            Self::AnalyticsEventsListByCorrelationId(_) => "analytics.events.listByCorrelationId",
            Self::AnalyticsHooksGet(_) => "analytics.hooks.get",
            Self::AnalyticsHooksList(_) => "analytics.hooks.list",
            Self::AnalyticsWaitsGet(_) => "analytics.waits.get",
            Self::AnalyticsWaitsList(_) => "analytics.waits.list",
        }
    }

    /// Reports whether the call is one of the `analytics.*` calls.
    pub fn is_analytics(&self) -> bool {
        self.method().starts_with("analytics.")
    }
}

/// The page of a list to read.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct PaginationOptions {
    /// Continues after the page that returned it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// The most items to return; the call's default when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// The order by creation time; the call's default when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort_order: Option<SortOrder>,
}

/// An order by creation time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SortOrder {
    /// Oldest first.
    Asc,
    /// Newest first.
    Desc,
}

/// The payloads a read returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ResolveData {
    /// Payloads are returned.
    #[default]
    All,
    /// Payloads are left out; everything else is returned.
    None,
    /// On a page of a run's log, payloads are returned, but the World may
    /// leave out the inputs step creations record, which a replay never
    /// reads. Elsewhere the same as `all`.
    #[serde(rename = "skip-step-inputs")]
    SkipStepInputs,
}

impl ResolveData {
    /// Reports whether payloads are left out.
    pub fn is_none(self) -> bool {
        self == Self::None
    }
}

/// The arguments of `runs.list`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunsListInput {
    /// Lists only runs of this workflow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_name: Option<String>,
    /// Lists only runs in one of these statuses. An empty list matches no
    /// run; `None` leaves the filter unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<Vec<Status>>,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
    /// Whether the runs carry their payloads.
    #[serde(default, skip_serializing_if = "is_all")]
    pub resolve_data: ResolveData,
}

/// The arguments of `runs.setAttributes`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunsSetAttributesInput {
    /// The run.
    pub run_id: RunId,
    /// The changes, applied in order.
    pub changes: Vec<AttributeChange>,
    /// Permits keys with the reserved `$` prefix.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_reserved_attributes: bool,
}

/// The arguments of `runs.deleteDataMany`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunsDeleteDataManyInput {
    /// The runs, from 1 to 100 distinct IDs.
    pub run_ids: Vec<RunId>,
}

/// The arguments of `steps.get`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepsGetInput {
    /// The step's run.
    pub run_id: RunId,
    /// The step.
    pub step_id: StepId,
    /// Whether the step carries its payloads.
    #[serde(default, skip_serializing_if = "is_all")]
    pub resolve_data: ResolveData,
}

/// The arguments of `steps.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepsListInput {
    /// The run.
    pub run_id: RunId,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
    /// Whether the steps carry their payloads.
    #[serde(default, skip_serializing_if = "is_all")]
    pub resolve_data: ResolveData,
}

/// The arguments of `events.listByCorrelationId`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsListByCorrelationIdInput {
    /// The run the correlation ID belongs to.
    pub run_id: RunId,
    /// The step, hook or wait.
    pub correlation_id: CorrelationId,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
    /// Whether the events carry their payloads.
    #[serde(default, skip_serializing_if = "is_all")]
    pub resolve_data: ResolveData,
}

/// The arguments of `hooks.get`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HooksGetInput {
    /// The hook.
    pub hook_id: HookId,
    /// Whether the hook carries its metadata.
    #[serde(default, skip_serializing_if = "is_all")]
    pub resolve_data: ResolveData,
}

/// The arguments of `hooks.getByToken`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HooksGetByTokenInput {
    /// The hook's token.
    pub token: String,
    /// Whether the hook carries its metadata.
    #[serde(default, skip_serializing_if = "is_all")]
    pub resolve_data: ResolveData,
}

/// The arguments of `hooks.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HooksListInput {
    /// Lists only this run's hooks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
    /// Whether the hooks carry their metadata.
    #[serde(default, skip_serializing_if = "is_all")]
    pub resolve_data: ResolveData,
}

/// The arguments of `streams.close`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StreamsCloseInput {
    /// The run.
    pub run_id: RunId,
    /// The stream's name.
    pub name: String,
}

/// The arguments of `streams.getChunks`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StreamsGetChunksInput {
    /// The run.
    pub run_id: RunId,
    /// The stream's name.
    pub name: String,
    /// Continues after the page that returned it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Without a cursor, the first chunk to read. A negative index counts
    /// back from the stream's end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_index: Option<i64>,
    /// The most chunks to return; the World's default when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// How long to wait for a chunk when there is none to read yet and the
    /// stream is open. A World that cannot wait answers at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<Millis>,
}

/// The arguments of `streams.getInfo`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StreamsGetInfoInput {
    /// The run.
    pub run_id: RunId,
    /// The stream's name.
    pub name: String,
}

/// The arguments of `streams.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StreamsListInput {
    /// The run.
    pub run_id: RunId,
}

/// The arguments of `analytics.runs.get`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsRunsGetInput {
    /// The run.
    pub run_id: RunId,
}

/// The arguments of `analytics.runs.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsRunsListInput {
    /// Lists only runs of this workflow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_name: Option<String>,
    /// Lists only runs in this status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<Status>,
    /// Lists only runs that were active at or after this time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<Timestamp>,
    /// Lists only runs created at or before this time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_time: Option<Timestamp>,
    /// Lists only runs that carry every one of these attributes, at most 8.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, String>,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
}

/// The arguments of `analytics.attributes.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsAttributesListInput {
    /// Counts only runs of this workflow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_name: Option<String>,
    /// Counts only runs that were active at or after this time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<Timestamp>,
    /// Counts only runs created at or before this time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_time: Option<Timestamp>,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
}

/// The arguments of `analytics.steps.get`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsStepsGetInput {
    /// The step's run.
    pub run_id: RunId,
    /// The step.
    pub step_id: StepId,
}

/// The arguments of `analytics.steps.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsStepsListInput {
    /// The run.
    pub run_id: RunId,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
}

/// The arguments of `analytics.events.get`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsEventsGetInput {
    /// The event's run.
    pub run_id: RunId,
    /// The event.
    pub event_id: EventId,
}

/// The arguments of `analytics.events.getMany`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsEventsGetManyInput {
    /// The events' run.
    pub run_id: RunId,
    /// The events, at most 100 distinct IDs.
    pub event_ids: Vec<EventId>,
}

/// The arguments of `analytics.events.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsEventsListInput {
    /// The run.
    pub run_id: RunId,
    /// Lists only events of this type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_type: Option<EventType>,
    /// Lists only events of this step, hook or wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<CorrelationId>,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
}

/// The arguments of `analytics.events.listByCorrelationId`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsEventsListByCorrelationIdInput {
    /// The run the correlation ID belongs to.
    pub run_id: RunId,
    /// The step, hook or wait.
    pub correlation_id: CorrelationId,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
}

/// The arguments of `analytics.hooks.get`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsHooksGetInput {
    /// The hook.
    pub hook_id: HookId,
    /// The hook's run, when the caller knows it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
}

/// The arguments of `analytics.hooks.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsHooksListInput {
    /// The run.
    pub run_id: RunId,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
}

/// The arguments of `analytics.waits.get`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsWaitsGetInput {
    /// The wait's run.
    pub run_id: RunId,
    /// The wait's correlation ID.
    pub wait_id: CorrelationId,
}

/// The arguments of `analytics.waits.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsWaitsListInput {
    /// The run.
    pub run_id: RunId,
    /// Lists only waits in this status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<WaitStatus>,
    /// The page to read.
    #[serde(default)]
    pub pagination: PaginationOptions,
}

/// The result of a client call, by call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum ClientResult {
    /// The result of `runs.list`.
    Runs(PaginatedResponse<Run>),
    /// The result of `runs.setAttributes`: the run's attributes after the
    /// changes.
    Attributes(BTreeMap<String, String>),
    /// The result of `runs.deleteDataMany`.
    DeletedData(DeleteRunsDataResult),
    /// The result of `steps.get`.
    Step(Box<Step>),
    /// The result of `steps.list`.
    Steps(PaginatedResponse<Step>),
    /// The result of `events.listByCorrelationId`.
    CorrelatedEvents(PaginatedResponse<Event>),
    /// The result of `hooks.get`.
    Hook(Box<Hook>),
    /// The result of `hooks.list`.
    Hooks(PaginatedResponse<Hook>),
    /// The result of `streams.getChunks`.
    StreamChunks(StreamChunksResponse),
    /// The result of `streams.getInfo`.
    StreamInfo(StreamInfoResponse),
    /// The result of `streams.list`.
    StreamNames(Vec<String>),
    /// The result of `analytics.runs.get`.
    AnalyticsRun(Box<AnalyticsRun>),
    /// The result of `analytics.runs.list`.
    AnalyticsRuns(PaginatedResponse<AnalyticsRun>),
    /// The result of `analytics.attributes.list`.
    AnalyticsAttributes(PaginatedResponse<AnalyticsAttributeKey>),
    /// The result of `analytics.steps.get`.
    AnalyticsStep(Box<AnalyticsStep>),
    /// The result of `analytics.steps.list`.
    AnalyticsSteps(PaginatedResponse<AnalyticsStep>),
    /// The result of `analytics.events.get`.
    AnalyticsEvent(Box<AnalyticsEvent>),
    /// The result of `analytics.events.getMany`: the events found, in the
    /// order asked.
    AnalyticsEventsByIds(Vec<AnalyticsEvent>),
    /// The result of `analytics.events.list` and
    /// `analytics.events.listByCorrelationId`.
    AnalyticsEvents(PaginatedResponse<AnalyticsEvent>),
    /// The result of `analytics.hooks.get`.
    AnalyticsHook(Box<AnalyticsHook>),
    /// The result of `analytics.hooks.list`.
    AnalyticsHooks(PaginatedResponse<AnalyticsHook>),
    /// The result of `analytics.waits.get`.
    AnalyticsWait(Box<AnalyticsWait>),
    /// The result of `analytics.waits.list`.
    AnalyticsWaits(PaginatedResponse<AnalyticsWait>),
    /// The result of a call with no output.
    Done,
}

/// A page of a list of items.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "{T}List"))]
#[serde(rename_all = "camelCase")]
pub struct PaginatedResponse<T> {
    /// The items.
    pub data: Vec<T>,
    /// Continues with the next page. Some Worlds return one on the last page
    /// too, which reads an empty page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Reports that more items follow.
    pub has_more: bool,
    /// The time window a World that limits how far back it reads searched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_info: Option<PageInfo>,
}

impl<T> Default for PaginatedResponse<T> {
    fn default() -> Self {
        Self {
            data: Vec::new(),
            cursor: None,
            has_more: false,
            page_info: None,
        }
    }
}

/// The time window a list searched, from a World that limits how far back
/// it reads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct PageInfo {
    /// The days the list searched.
    pub current_lookback_days: f64,
    /// The most days the World searches.
    pub max_lookback_days: f64,
    /// The start of the window searched.
    pub current_window_start: Timestamp,
    /// The start of the widest window the World searches.
    pub max_window_start: Timestamp,
    /// Reports that a plan with a wider window is available.
    pub upgrade_available: bool,
}

/// What `runs.deleteDataMany` did: a result per run, in the order asked,
/// and their counts.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct DeleteRunsDataResult {
    /// The count of each outcome.
    pub summary: DeleteDataSummary,
    /// The outcome of each run.
    pub results: Vec<DeleteRunDataResult>,
}

/// The counts of `runs.deleteDataMany`'s outcomes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct DeleteDataSummary {
    /// The runs asked for.
    pub requested: u32,
    /// Runs whose data this call deleted.
    pub deleted: u32,
    /// Runs whose data was already gone.
    pub already_deleted: u32,
    /// Runs that have not finished.
    pub skipped: u32,
    /// Runs cancelled before they were created.
    pub not_created: u32,
    /// IDs of no run.
    pub not_found: u32,
    /// Runs whose deletion failed.
    pub failed: u32,
}

impl DeleteDataSummary {
    /// Counts the outcomes of `results`.
    pub fn of(results: &[DeleteRunDataResult]) -> Self {
        let mut summary = Self {
            requested: results.len() as u32,
            ..Self::default()
        };
        for result in results {
            let count = match result.outcome {
                DeleteDataOutcome::Deleted => &mut summary.deleted,
                DeleteDataOutcome::AlreadyDeleted => &mut summary.already_deleted,
                DeleteDataOutcome::Skipped => &mut summary.skipped,
                DeleteDataOutcome::NotCreated => &mut summary.not_created,
                DeleteDataOutcome::NotFound => &mut summary.not_found,
                DeleteDataOutcome::Failed => &mut summary.failed,
            };
            *count += 1;
        }
        summary
    }
}

/// The outcome of deleting one run's data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct DeleteRunDataResult {
    /// The run.
    pub run_id: RunId,
    /// What happened.
    pub outcome: DeleteDataOutcome,
    /// Why a run was skipped, such as `run_not_terminal`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The status of a skipped run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<Status>,
    /// The error code of a failed deletion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Reports whether retrying a failed deletion may succeed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
}

impl DeleteRunDataResult {
    /// A result with no details.
    pub fn new(run_id: RunId, outcome: DeleteDataOutcome) -> Self {
        Self {
            run_id,
            outcome,
            reason: None,
            status: None,
            code: None,
            retryable: None,
        }
    }
}

/// The outcome of deleting one run's data. Deleting data never deletes the
/// run's metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum DeleteDataOutcome {
    /// This call deleted the run's data.
    Deleted,
    /// The run's data was already gone.
    AlreadyDeleted,
    /// The run has not finished; nothing was deleted.
    Skipped,
    /// The run was cancelled before it was created.
    NotCreated,
    /// No run has the ID.
    NotFound,
    /// The deletion did not complete.
    Failed,
}

/// A page of a stream's chunks.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StreamChunksResponse {
    /// The chunks, in index order.
    pub data: Vec<StreamChunk>,
    /// Continues with the next page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Reports that more chunks are already written.
    pub has_more: bool,
    /// Reports that the stream is closed and this page holds its last chunk.
    pub done: bool,
}

/// A chunk of a stream.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StreamChunk {
    /// The chunk's index, from 0.
    pub index: u64,
    /// The chunk's bytes.
    pub data: Payload,
}

/// A stream's state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StreamInfoResponse {
    /// The index of the last chunk, or -1 for a stream without chunks.
    pub tail_index: i64,
    /// Reports that the stream is closed.
    pub done: bool,
}

/// A run's metadata, without payloads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsRun {
    /// The run's ID.
    pub run_id: RunId,
    /// The run's status.
    pub status: Status,
    /// The deployment the run is pinned to.
    #[serde(default)]
    pub deployment_id: String,
    /// The workflow the run executes.
    pub workflow_name: String,
    /// The spec version the run was created with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec_version: Option<u32>,
    /// The run's attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, String>,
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
    /// Classifies a failure the runtime caused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    /// The version of the Workflow SDK core that started the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_core_version: Option<String>,
    /// Reports whether the run's payloads are encrypted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_encryption_enabled: Option<bool>,
}

/// A step's metadata, without payloads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsStep {
    /// The step's run.
    pub run_id: RunId,
    /// The step's ID.
    pub step_id: StepId,
    /// The step's registered name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_name: Option<String>,
    /// The step's status.
    pub status: Status,
    /// The number of attempts started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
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
    /// Classifies a failure the runtime caused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    /// The version of the Workflow SDK core that started the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_core_version: Option<String>,
    /// Reports whether the run's payloads are encrypted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_encryption_enabled: Option<bool>,
    /// The instance that ran the step's last attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_instance_id: Option<String>,
}

/// An event's metadata, without its data.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsEvent {
    /// The event's run.
    pub run_id: RunId,
    /// The event's ID.
    pub event_id: EventId,
    /// The event's type.
    pub event_type: EventType,
    /// The step, hook or wait the event belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<CorrelationId>,
    /// The entity the event belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entity_id: Option<String>,
    /// The name of the event's step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_name: Option<String>,
    /// The workflow of the event's run.
    pub workflow_name: String,
    /// The deployment of the event's run.
    #[serde(default)]
    pub deployment_id: String,
    /// The spec version of the writer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec_version: Option<u32>,
    /// When the event's run was created.
    pub run_created_at: Timestamp,
    /// When the event was appended.
    pub created_at: Timestamp,
    /// The region that wrote the event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// The platform's ID of the request that wrote the event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vercel_id: Option<String>,
    /// The ID of the request that wrote the event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// The instance that wrote the event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_instance_id: Option<String>,
    /// When a wait_created's wait is due.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_at: Option<Timestamp>,
    /// When a step_retrying's next attempt may start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<Timestamp>,
    /// Classifies a failure the runtime caused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    /// The version of the Workflow SDK core that started the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_core_version: Option<String>,
    /// A hook_created's webhook flag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_webhook: Option<bool>,
    /// A hook_created's system flag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_system: Option<bool>,
    /// Reports whether the run's payloads are encrypted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_encryption_enabled: Option<bool>,
}

/// A hook's metadata, without its metadata payload.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsHook {
    /// The hook's run.
    pub run_id: RunId,
    /// The hook's ID.
    pub hook_id: HookId,
    /// The hook's state, from its latest event.
    pub status: AnalyticsHookStatus,
    /// When the hook was created.
    pub created_at: Timestamp,
    /// When the hook last changed.
    pub updated_at: Timestamp,
    /// When the hook last received a payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub received_at: Option<Timestamp>,
    /// When the hook was disposed of.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disposed_at: Option<Timestamp>,
    /// Reports that HTTP requests to the hook's URL resume it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_webhook: Option<bool>,
    /// Reports that the framework created the hook for its own use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_system: Option<bool>,
    /// The version of the Workflow SDK core that started the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_core_version: Option<String>,
    /// Reports whether the run's payloads are encrypted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_encryption_enabled: Option<bool>,
}

/// A hook's state, from its latest event.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum AnalyticsHookStatus {
    /// The hook was created and has received nothing.
    Created,
    /// The hook received a payload.
    Received,
    /// The hook was disposed of.
    Disposed,
    /// Another run held the hook's token.
    Conflict,
}

/// A wait's metadata.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsWait {
    /// The wait's run.
    pub run_id: RunId,
    /// The wait's correlation ID.
    pub wait_id: CorrelationId,
    /// The wait's status.
    pub status: WaitStatus,
    /// When the wait is due.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_at: Option<Timestamp>,
    /// When the wait was created.
    pub created_at: Timestamp,
    /// When the wait last changed.
    pub updated_at: Timestamp,
    /// When the wait completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<Timestamp>,
    /// The version of the Workflow SDK core that started the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_core_version: Option<String>,
    /// Reports whether the run's payloads are encrypted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_encryption_enabled: Option<bool>,
}

/// An attribute key and the runs that carry it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AnalyticsAttributeKey {
    /// The key.
    pub key: String,
    /// The runs that carry it.
    pub run_count: u64,
    /// When the first of them was created.
    pub first_seen_at: Timestamp,
    /// When the last of them changed.
    pub last_seen_at: Timestamp,
}

impl Run {
    /// Leaves out the payloads a read with [`ResolveData::None`] leaves
    /// out: the input and the output.
    pub fn strip_data(&mut self) {
        self.input = None;
        self.output = None;
    }
}

impl Step {
    /// Leaves out the payloads a read with [`ResolveData::None`] leaves
    /// out: the input and the output.
    pub fn strip_data(&mut self) {
        self.input = None;
        self.output = None;
    }
}

impl Hook {
    /// Leaves out the payload a read with [`ResolveData::None`] leaves out:
    /// the metadata.
    pub fn strip_data(&mut self) {
        self.metadata = None;
    }
}

impl Event {
    /// Leaves out the payload a read with [`ResolveData::None`] leaves out,
    /// as the Workflow SDK's `stripEventDataRefs` does: the input of
    /// run_created, run_started, step_created and step_started, the output
    /// of run_completed, the result of step_completed, the error of
    /// run_failed, step_failed and step_retrying, the metadata of
    /// hook_created and the payload of hook_received.
    pub fn strip_data(&mut self) {
        match &mut self.kind {
            EventKind::RunCreated(data) => data.input = Payload::default(),
            EventKind::RunStarted(Some(data)) => data.input = Payload::default(),
            EventKind::RunCompleted(data) => data.output = None,
            EventKind::RunFailed(data) => data.error = None,
            EventKind::StepCreated(data) => data.input = Payload::default(),
            EventKind::StepStarted(data) => data.input = None,
            EventKind::StepCompleted(data) => data.result = None,
            EventKind::StepFailed(data) | EventKind::StepRetrying(data) => data.error = None,
            EventKind::HookCreated(data) => data.metadata = None,
            EventKind::HookReceived(data) => data.payload = None,
            _ => {}
        }
    }
}

pub(crate) fn is_first_page(value: &PaginationOptions) -> bool {
    *value == PaginationOptions::default()
}

pub(crate) fn is_all(value: &ResolveData) -> bool {
    *value == ResolveData::All
}

fn is_false(value: &bool) -> bool {
    !*value
}
