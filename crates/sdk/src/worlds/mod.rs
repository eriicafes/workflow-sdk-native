//! The backend runs are recorded in.
//!
//! A [`World`] holds runs, their steps, event logs, hooks and streams, and a
//! queue, each a namespace as in `@workflow/world`: `world.runs().get(..)`,
//! `world.events().list(..)`. Its queue hands each delivery to an
//! [`Executor`], bound to a [`Runtime`] of the World.
//!
//! The members `@workflow/world` marks optional have defaults a World
//! overrides when it does better: [`Runs::get_many`] reads each run,
//! [`Runs::wait_for_terminal_status`] reads the run until it ends,
//! [`Runs::cancel_many`] is unsupported, so callers cancel one run at a
//! time, [`Events::subscribe`] offers no feed, [`World::start`] and
//! [`World::close`] do nothing, and [`World::base_url`] is
//! [`default_base_url`]'s. A World that overrides `get_many`,
//! `cancel_many` or `subscribe` lists it in [`World::features`]
//! (`get_many`, `cancel_many`, `events_feed`), which callers choose by:
//! the defaults are not batch operations or feeds.
//!
//! The SDK's Worlds are its submodules, each behind its feature:
//! [`local`] (the Workflow SDK's Local World), [`postgres`] (the Workflow
//! SDK's Postgres World), [`vercel`] (Vercel's World) and [`remote`] (a
//! World a World Remote server serves). `testing`, behind the `testing`
//! feature, tests workflows on a temporary Local World and holds the World
//! conformance suite.

#[cfg(feature = "local")]
pub mod local;
#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "remote")]
pub mod remote;
#[cfg(feature = "testing")]
pub mod testing;
#[cfg(feature = "vercel")]
pub mod vercel;

mod analytics;
mod base_url;
mod dispatch;
mod errors;
mod inputs;
mod locks;
#[cfg(any(feature = "local", feature = "vercel", feature = "postgres"))]
pub(crate) mod serial;
mod streams;
mod world;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub use workflow_native_core::protocol::client::{
    AnalyticsAttributeKey, AnalyticsAttributesListInput, AnalyticsEvent, AnalyticsEventRef,
    AnalyticsEventsGetManyInput, AnalyticsEventsListByCorrelationIdInput, AnalyticsEventsListInput,
    AnalyticsHook, AnalyticsHookRef, AnalyticsRun, AnalyticsRunScopedInput, AnalyticsRunsListInput,
    AnalyticsStep, AnalyticsStepRef, AnalyticsWait, AnalyticsWaitRef, AnalyticsWaitsListInput,
    ClientCall, ClientResult, DeleteDataOutcome, DeleteDataResult, DeleteDataSummary,
    DeleteRunDataResult, EventsListByCorrelationIdInput, HooksGetByTokenInput, HooksGetInput,
    HooksListInput, Page, Pagination, ResolveData, RunRef, RunsDeleteDataManyInput, RunsListInput,
    RunsSetAttributesInput, SortOrder, StepsGetInput, StepsListInput, StreamChunksPage, StreamInfo,
    StreamRef, StreamsGetChunksInput,
};
pub use workflow_native_core::protocol::entities::{Hook, Run, Step};
pub use workflow_native_core::protocol::event::Event;
pub use workflow_native_core::protocol::payload::Payload;
pub use workflow_native_core::protocol::queue::{
    HealthCheckPayload, LockTickPayload, QueueBatchInput, QueueBatchItem, QueueHandlerResult,
    QueueInput, QueueMeta, QueueOptions, QueuePayload, QueueResult, WorkflowInvokePayload,
};
pub use workflow_native_core::protocol::world::{
    Capabilities, EventBatchResult, EventResult, EventsCreateBatchInput, EventsCreateInput,
    EventsGetInput, EventsListInput, EventsPage, Features, LockTickParams, LockTickResult,
    RunsGetEncryptionKeyInput, RunsGetInput, StreamsWriteMultiInput,
    WAIT_CONTINUATION_MAX_DELAY_MS, WorldCall, WorldError, WorldErrorCode, WorldResult,
};

pub use self::analytics::{
    Analytics, AnalyticsAttributes, AnalyticsEvents, AnalyticsHooks, AnalyticsRuns, AnalyticsSteps,
    AnalyticsWaits,
};
pub use self::base_url::{default_base_url, normalize_base_url};
#[cfg(feature = "handlers")]
pub(crate) use self::dispatch::client_call;
pub(crate) use self::dispatch::{call, queue_each};
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
pub(crate) use self::dispatch::{namespace_accessors, serve_namespaces, served_flag};
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
pub(crate) use self::errors::unexpected;
pub use self::errors::{unsupported, world_error};
pub use self::inputs::{
    BULK_CANCEL_MAX_RUN_IDS, BulkCancelWorkflowRunResult, BulkCancelWorkflowRunsRequest,
    BulkCancelWorkflowRunsResult, CancelManySummary, CancelOutcome, EventFeed,
    EventsSubscribeInput, RunsGetManyInput, RunsWaitForTerminalStatusInput,
};
pub use self::locks::WorldLocks;
#[cfg(any(feature = "vercel", feature = "remote"))]
pub(crate) use self::streams::direct_write_session;
pub use self::streams::{
    StreamWriteSession, Streams, StreamsCreateWriteSessionInput, create_write_session,
};
pub use self::world::{Events, Hooks, Runs, Steps, World, get_each};
pub use crate::clock::Clock;
pub use crate::runtime::{BoundExecutor, Executor, Runtime};

/// A boxed future a [`World`] returns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The results of a queued batch, one per message in order.
pub type QueueBatchResult = Vec<Result<QueueResult, WorldError>>;

/// The answer to a `run_started` of a run that started, which the World
/// rules refuse as `run_already_started`: the run and no event, as the
/// Workflow SDK's Worlds answer it, an in-band one having allocated no
/// slots.
#[cfg(any(feature = "local", feature = "postgres"))]
pub(crate) fn started_run(run: Run, in_band: bool) -> WorldResult {
    WorldResult::Event(Box::new(EventResult {
        event: None,
        events: Vec::new(),
        has_more: false,
        run: Some(run),
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        allocated: in_band.then_some(0),
        max_events: None,
        lock_handoffs: Vec::new(),
        lock_tick: None,
    }))
}
