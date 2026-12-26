//! What a [`Run`] handle and a [`Client`] do besides starting runs and
//! waiting for them: cancel runs, wake their sleeps, delete their data,
//! read their metadata and look hooks up, as the Workflow SDK's `Run`,
//! `cancelRuns`, `deleteRuns` and `getHookByToken` do.
//!
//! Each call works outside workflow code, where it runs at once, and in
//! workflow code, where it runs as a built-in step scheduled inline, so it
//! is recorded and a replay returns what the first delivery got.

use std::marker::PhantomData;
use std::time::SystemTime;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use workflow_sdk_rs_core::protocol::client::ResolveData;
use workflow_sdk_rs_core::protocol::entities;
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::world::{
    EventsListInput, EventsPage, RunsGetInput, WorldErrorCode,
};

use crate::builtin_steps::{self, BUILTIN_STEPS};
use crate::client::{Client, Run, default_client, world_failure};
use crate::registry::StepEntry;
use crate::worlds::{
    BulkCancelWorkflowRunsResult, DeleteDataResult, DeleteRunDataResult, Hook,
    HooksGetByTokenInput, HooksListInput, Page, RunRef, RunsListInput, Step, StepsListInput, World,
};
use crate::{Error, executor};

/// The options of [`Run::wake_up_with`], as the Workflow SDK's
/// `StopSleepOptions` holds them: [`StopSleepOptions::new`] wakes as
/// [`Run::wake_up`] does, and each method sets one option.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopSleepOptions {
    #[serde(default)]
    correlation_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
}

impl StopSleepOptions {
    /// Returns the options of a wake-up of every pending sleep.
    pub fn new() -> Self {
        Self::default()
    }

    /// Wakes only the sleeps with these correlation IDs.
    pub fn correlation_ids<I>(mut self, ids: I) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        self.correlation_ids = ids.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the queue namespace of the run's deployment, which the run is
    /// queued on. Without it the wake-up uses the namespace the run's
    /// start recorded, or else the one `WORKFLOW_QUEUE_NAMESPACE` names.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }
}

/// The options of [`Run::cancel_with`] and [`cancel_runs`], as the
/// Workflow SDK's `CancelRunOptions` holds them: [`CancelRunOptions::new`]
/// cancels as [`Run::cancel`] does, and each method sets one option.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CancelRunOptions {
    cancel_reason: Option<String>,
}

impl CancelRunOptions {
    /// Returns the options of a cancel without a reason.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the reason recorded on each `run_cancelled`, at most 512
    /// characters.
    pub fn cancel_reason(mut self, reason: impl Into<String>) -> Self {
        self.cancel_reason = Some(reason.into());
        self
    }
}

/// What [`Run::wake_up`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopSleepResult {
    /// The pending sleeps the call woke. For a run of spec version 9 or
    /// later, the sleeps it asked the run's orchestrator to complete.
    pub stopped_count: usize,
}

impl<T> Run<T> {
    /// Cancels the run, as the Workflow SDK's `run.cancel()` does: records
    /// its `run_cancelled` out of band, wakes the run, wakes the runs its
    /// released lock slots were handed to, and resumes the completion hook
    /// of the run that started it, so a parent waiting on it sees it
    /// cancelled. In workflow code, in a step.
    pub async fn cancel(&self) -> Result<(), Error> {
        self.cancel_with(CancelRunOptions::default()).await
    }

    /// Cancels the run as [`cancel`](Self::cancel) does, recording
    /// [`options.cancel_reason`](CancelRunOptions::cancel_reason) on its
    /// `run_cancelled`.
    pub async fn cancel_with(&self, options: CancelRunOptions) -> Result<(), Error> {
        let input = CancelInput {
            run_id: self.id.0.clone(),
            reason: options.cancel_reason,
        };
        builtin_steps::client_call(&RUN_CANCEL, &self.client(), input, run_cancel).await
    }

    /// Wakes every pending sleep of the run early, as the Workflow SDK's
    /// `run.wakeUp()` does. In workflow code, in a step.
    pub async fn wake_up(&self) -> Result<StopSleepResult, Error> {
        self.wake_up_with(StopSleepOptions::default()).await
    }

    /// Wakes the run's pending sleeps that `options` names early. A run of
    /// spec version 9 or later has its orchestrator complete them, which is
    /// best effort while one of its deliveries is running.
    pub async fn wake_up_with(&self, options: StopSleepOptions) -> Result<StopSleepResult, Error> {
        let input = WakeUpInput {
            run_id: self.id.0.clone(),
            options,
        };
        builtin_steps::client_call(&RUN_WAKE_UP, &self.client(), input, run_wake_up).await
    }

    /// Deletes the stored data of the finished run, as
    /// [`delete_runs`](Client::delete_runs) does, and returns its outcome. A
    /// run that has not finished is `skipped`. In workflow code, in a step.
    pub async fn delete(&self) -> Result<DeleteRunDataResult, Error> {
        let client = self.client();
        let mut result = builtin_steps::client_call(
            &DELETE_RUNS,
            &client,
            vec![self.id.0.clone()],
            delete_runs_body,
        )
        .await?;
        result
            .results
            .pop()
            .ok_or_else(|| Error::new("the World answered no result for the run"))
    }

    /// Reports whether the run is recorded in its World. In workflow code,
    /// in a step.
    pub async fn exists(&self) -> Result<bool, Error> {
        Ok(self.info().await?.is_some())
    }

    /// The name of the workflow the run executes. In workflow code, in a
    /// step.
    pub async fn workflow_name(&self) -> Result<String, Error> {
        Ok(self.found_info().await?.workflow_name)
    }

    /// When the run was created. In workflow code, in a step.
    pub async fn created_at(&self) -> Result<SystemTime, Error> {
        Ok(crate::api::system_time(self.found_info().await?.created_at))
    }

    /// When the run started, or `None` before it starts. In workflow code,
    /// in a step.
    pub async fn started_at(&self) -> Result<Option<SystemTime>, Error> {
        Ok(self
            .found_info()
            .await?
            .started_at
            .map(crate::api::system_time))
    }

    /// When the run finished, or `None` before it finishes. In workflow
    /// code, in a step.
    pub async fn completed_at(&self) -> Result<Option<SystemTime>, Error> {
        Ok(self
            .found_info()
            .await?
            .completed_at
            .map(crate::api::system_time))
    }

    /// The run's metadata, `None` for a run that can't be found.
    async fn info(&self) -> Result<Option<RunInfo>, Error> {
        builtin_steps::client_call(&RUN_INFO, &self.client(), self.id.0.clone(), run_info).await
    }

    /// The run's metadata, failing as `WorkflowRunNotFoundError` for a run
    /// that can't be found.
    async fn found_info(&self) -> Result<RunInfo, Error> {
        self.info()
            .await?
            .ok_or_else(|| Error::run_not_found(&self.id.0))
    }

    fn client(&self) -> Client {
        Client::from_arc(self.world.clone())
    }
}

/// A run handle serializes as the Workflow SDK's `Run` does, as its ID and
/// the run that started it, so it can be a step's argument or result or a
/// workflow's. It deserializes into a handle on the World of the code that
/// reads it: the run's World in workflow code and in a step, and the
/// World [`set_world`](crate::set_world) set elsewhere.
impl<T> Serialize for Run<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        RunHandle {
            run_id: self.id.0.clone(),
            parent_run_id: self.parent.as_ref().map(|parent| parent.0.clone()),
        }
        .serialize(serializer)
    }
}

impl<'de, T> Deserialize<'de> for Run<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let handle = RunHandle::deserialize(deserializer)?;
        let world = current_client().map_err(serde::de::Error::custom)?.world;
        Ok(Run {
            id: RunId(handle.run_id),
            world,
            parent: handle.parent_run_id.map(RunId),
            _output: PhantomData,
        })
    }
}

/// A run handle as it is serialized.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunHandle {
    run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    parent_run_id: Option<String>,
}

impl Client {
    /// The World the client calls, to read and list what it stores, such
    /// as `client.world().runs().list(...)`.
    pub fn world(&self) -> &std::sync::Arc<dyn World> {
        &self.world
    }

    /// Cancels several runs and returns each one's outcome, in their order,
    /// as the Workflow SDK's `cancelRuns` does: in one call on a World with
    /// `runs.cancelMany`, after which the parent of each run it cancelled
    /// is notified, and otherwise one run at a time as [`Run::cancel`]
    /// does, at most 20 at once, reporting a cancellation that failed as
    /// `failed` with the code `internal_error`.
    /// [`options.cancel_reason`](CancelRunOptions::cancel_reason) is
    /// recorded on each `run_cancelled`.
    ///
    /// It fails when `run_ids` is empty, holds an ID twice or holds more
    /// than [`BULK_CANCEL_MAX_RUN_IDS`](crate::worlds::BULK_CANCEL_MAX_RUN_IDS)
    /// IDs. In workflow code, in a step.
    pub async fn cancel_runs<I, S>(
        &self,
        run_ids: I,
        options: CancelRunOptions,
    ) -> Result<BulkCancelWorkflowRunsResult, Error>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let input = CancelRunsInput {
            run_ids: run_ids.into_iter().map(Into::into).collect(),
            reason: options.cancel_reason,
        };
        builtin_steps::client_call(&CANCEL_RUNS, self, input, cancel_runs_body).await
    }

    /// Deletes the stored data of up to 100 finished runs, as the Workflow
    /// SDK's `deleteRuns` does: their inputs, outputs and errors, and the
    /// payloads of their steps, events, hooks and streams. Their metadata
    /// stays, and their payloads read as expired. This can't be undone.
    ///
    /// A run that has not finished is answered `skipped` and left running.
    /// Each run's outcome is returned, in their order. In a step, runs
    /// that failed retryably are sent again once after a second, and the
    /// step is retried when some still fail; elsewhere they are returned
    /// for the caller to retry.
    ///
    /// It fails when `run_ids` is empty, holds an ID twice or more than 100
    /// IDs, and when the World can't delete run data. In workflow code, in
    /// a step.
    pub async fn delete_runs<I, S>(&self, run_ids: I) -> Result<DeleteDataResult, Error>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let run_ids: Vec<String> = run_ids.into_iter().map(Into::into).collect();
        builtin_steps::client_call(&DELETE_RUNS, self, run_ids, delete_runs_body).await
    }

    /// Reads the hook that holds `token`, as the Workflow SDK's
    /// `getHookByToken` does. A hook kept by its token's retention is read
    /// after its run ends, but can't be resumed. A token no hook holds
    /// fails as `HookNotFoundError`. In workflow code, in a step.
    pub async fn get_hook_by_token(&self, token: &str) -> Result<Hook, Error> {
        builtin_steps::client_call(
            &GET_HOOK_BY_TOKEN,
            self,
            token.to_owned(),
            get_hook_by_token_body,
        )
        .await
    }

    /// Lists runs, newest first unless the pagination says otherwise.
    pub async fn list_runs(&self, input: RunsListInput) -> Result<Page<entities::Run>, Error> {
        self.world.runs().list(input).await.map_err(world_failure)
    }

    /// Lists a run's steps.
    pub async fn list_steps(&self, input: StepsListInput) -> Result<Page<Step>, Error> {
        self.world.steps().list(input).await.map_err(world_failure)
    }

    /// Lists a run's events.
    pub async fn list_events(&self, input: EventsListInput) -> Result<EventsPage, Error> {
        self.world.events().list(input).await.map_err(world_failure)
    }

    /// Lists hooks.
    pub async fn list_hooks(&self, input: HooksListInput) -> Result<Page<Hook>, Error> {
        self.world.hooks().list(input).await.map_err(world_failure)
    }

    /// Lists the names of a run's streams.
    pub async fn list_streams(&self, run_id: &str) -> Result<Vec<String>, Error> {
        let input = RunRef {
            run_id: RunId(run_id.to_owned()),
        };
        self.world
            .streams()
            .list(input)
            .await
            .map_err(world_failure)
    }
}

/// Cancels several runs, as [`Client::cancel_runs`] does, on the World of
/// the code that calls it: the run's World in workflow code and in a step,
/// and the World [`set_world`](crate::set_world) set elsewhere.
pub async fn cancel_runs<I, S>(
    run_ids: I,
    options: CancelRunOptions,
) -> Result<BulkCancelWorkflowRunsResult, Error>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    current_client()?.cancel_runs(run_ids, options).await
}

/// Deletes the stored data of finished runs, as [`Client::delete_runs`]
/// does, on the World of the code that calls it.
pub async fn delete_runs<I, S>(run_ids: I) -> Result<DeleteDataResult, Error>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    current_client()?.delete_runs(run_ids).await
}

/// Reads the hook that holds `token`, as [`Client::get_hook_by_token`] does, on
/// the World of the code that calls it.
pub async fn get_hook_by_token(token: &str) -> Result<Hook, Error> {
    current_client()?.get_hook_by_token(token).await
}

/// A client of the World of the code that calls it: the run's World in
/// workflow code and in a step, and the World `set_world` set elsewhere.
fn current_client() -> Result<Client, Error> {
    if let Some(world) = executor::with_replay(|replay| replay.world.clone()) {
        return Ok(Client::from_arc(world));
    }
    default_client()
}

/// A run's metadata, as the step that reads it returns it.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunInfo {
    workflow_name: String,
    created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    started_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    completed_at: Option<i64>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CancelInput {
    run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WakeUpInput {
    run_id: String,
    options: StopSleepOptions,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CancelRunsInput {
    run_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[linkme::distributed_slice(BUILTIN_STEPS)]
static RUN_INFO: StepEntry = StepEntry {
    name: "step//workflow//run_info",
    max_retries: None,
    run: |input| Box::pin(builtin_steps::run(input, run_info)),
};

#[linkme::distributed_slice(BUILTIN_STEPS)]
static RUN_CANCEL: StepEntry = StepEntry {
    name: "step//workflow//run_cancel",
    max_retries: None,
    run: |input| Box::pin(builtin_steps::run(input, run_cancel)),
};

#[linkme::distributed_slice(BUILTIN_STEPS)]
static RUN_WAKE_UP: StepEntry = StepEntry {
    name: "step//workflow//run_wake_up",
    max_retries: None,
    run: |input| Box::pin(builtin_steps::run(input, run_wake_up)),
};

#[linkme::distributed_slice(BUILTIN_STEPS)]
static CANCEL_RUNS: StepEntry = StepEntry {
    name: "step//workflow//cancel_runs",
    max_retries: None,
    run: |input| Box::pin(builtin_steps::run(input, cancel_runs_body)),
};

#[linkme::distributed_slice(BUILTIN_STEPS)]
static DELETE_RUNS: StepEntry = StepEntry {
    name: "step//workflow//delete_runs",
    max_retries: None,
    run: |input| Box::pin(builtin_steps::run(input, delete_runs_body)),
};

#[linkme::distributed_slice(BUILTIN_STEPS)]
static GET_HOOK_BY_TOKEN: StepEntry = StepEntry {
    name: "step//workflow//get_hook_by_token",
    max_retries: None,
    run: |input| Box::pin(builtin_steps::run(input, get_hook_by_token_body)),
};

/// Reads a run's metadata, `None` for a run that can't be found.
async fn run_info(client: Client, run_id: String) -> Result<Option<RunInfo>, Error> {
    let input = RunsGetInput {
        run_id: RunId(run_id),
        resolve_data: ResolveData::None,
    };
    match client.world.runs().get(input).await {
        Ok(run) => Ok(Some(RunInfo {
            workflow_name: run.workflow_name,
            created_at: run.created_at.0,
            started_at: run.started_at.map(|at| at.0),
            completed_at: run.completed_at.map(|at| at.0),
        })),
        Err(error) if error.code == WorldErrorCode::NotFound => Ok(None),
        Err(error) => Err(world_failure(error)),
    }
}

/// Cancels a run.
async fn run_cancel(client: Client, input: CancelInput) -> Result<(), Error> {
    crate::runs::cancel_run(&client.world, &RunId(input.run_id), input.reason)
        .await
        .map_err(world_failure)
}

/// Wakes a run's pending sleeps.
async fn run_wake_up(client: Client, input: WakeUpInput) -> Result<StopSleepResult, Error> {
    let stopped_count = crate::runs::wake_up_run(
        &client.world,
        &RunId(input.run_id),
        &input.options.correlation_ids,
        input.options.namespace.as_deref(),
    )
    .await
    .map_err(world_failure)?;
    Ok(StopSleepResult { stopped_count })
}

/// Cancels several runs.
async fn cancel_runs_body(
    client: Client,
    input: CancelRunsInput,
) -> Result<BulkCancelWorkflowRunsResult, Error> {
    let run_ids = input.run_ids.into_iter().map(RunId).collect();
    crate::runs::cancel_runs(&client.world, run_ids, input.reason).await
}

/// Deletes the data of several runs.
async fn delete_runs_body(client: Client, run_ids: Vec<String>) -> Result<DeleteDataResult, Error> {
    crate::runs::delete_runs(&client.world, run_ids.into_iter().map(RunId).collect()).await
}

/// Reads a hook by its token.
async fn get_hook_by_token_body(client: Client, token: String) -> Result<Hook, Error> {
    let input = HooksGetByTokenInput {
        token: token.clone(),
        ..HooksGetByTokenInput::default()
    };
    match client.world.hooks().get_by_token(input).await {
        Ok(hook) => Ok(hook),
        Err(error) if error.code == WorldErrorCode::NotFound => {
            Err(Error::hook_not_found(&token).into_fatal())
        }
        Err(error) => Err(world_failure(error)),
    }
}
