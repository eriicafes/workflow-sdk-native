//! The World's storage: its runs, steps, events and hooks.

use super::*;
use std::time::Duration;
use workflow_sdk_rs_core::protocol::ids::RunId;

/// A World's storage, the Workflow SDK's `Storage` interface: its runs,
/// steps, event logs and hooks.
pub trait Storage: Send + Sync {
    /// The World's runs.
    fn runs(&self) -> &dyn Runs;

    /// The World's steps.
    fn steps(&self) -> &dyn Steps;

    /// The World's event logs.
    fn events(&self) -> &dyn Events;

    /// The World's hooks.
    fn hooks(&self) -> &dyn Hooks;
}

/// A World's runs.
pub trait Runs: Send + Sync {
    /// Reads a run.
    fn get(&self, input: RunsGetInput) -> BoxFuture<'_, Result<Run, WorldError>>;

    /// Lists runs, newest first unless the pagination says otherwise.
    fn list(
        &self,
        input: RunsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Run>, WorldError>>;

    /// Reads several runs: one per ID, in their order, `None` for an ID of
    /// no run. By default it reads each with [`get`](Self::get), as
    /// [`get_runs_each`] does; a World that reads them in one operation
    /// overrides it and lists `get_many` in its features.
    fn get_many(
        &self,
        input: RunsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<Option<Run>>, WorldError>> {
        Box::pin(get_runs_each(self, input))
    }

    /// Waits for a run to be completed, failed or cancelled and returns it,
    /// or returns it as it is once the input's timeout passes; a World may
    /// return earlier with a run still going. It fails as
    /// [`get`](Self::get) does. By default it reads the run with `get`
    /// until then, every 50 ms at first, doubling up to a second.
    fn wait_for_terminal_status(
        &self,
        input: RunsWaitForTerminalStatusInput,
    ) -> BoxFuture<'_, Result<Run, WorldError>> {
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + input.timeout;
            let mut delay = Duration::from_millis(50);
            Ok(loop {
                let get = RunsGetInput {
                    run_id: input.run_id.clone(),
                    resolve_data: input.resolve_data,
                };
                let run = self.get(get).await?;
                let now = tokio::time::Instant::now();
                if run.status.is_terminal() || now >= deadline {
                    break run;
                }
                tokio::time::sleep_until((now + delay).min(deadline)).await;
                delay = (delay * 2).min(Duration::from_secs(1));
            })
        })
    }

    /// Cancels several runs in one call and returns each one's outcome, in
    /// their order. It writes each run's `run_cancelled` only: the caller
    /// resumes the completion hooks of the parents of the runs it
    /// cancelled. Unsupported by default, where callers cancel the runs one
    /// at a time.
    fn cancel_many(
        &self,
        input: RunsCancelManyInput,
    ) -> BoxFuture<'_, Result<BulkCancelWorkflowRunsResult, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Err(unsupported("runs.cancelMany"))))
    }

    /// Changes a run's attributes outside its workflow and returns them. Feature `setAttributes`.
    fn set_attributes(
        &self,
        input: RunsSetAttributesInput,
    ) -> BoxFuture<'_, Result<BTreeMap<String, String>, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Err(unsupported("runs.setAttributes"))))
    }

    /// Deletes the payloads of finished runs. Feature `deleteData`.
    fn delete_data_many(
        &self,
        input: RunsDeleteDataManyInput,
    ) -> BoxFuture<'_, Result<DeleteRunsDataResult, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Err(unsupported("runs.deleteDataMany"))))
    }
}

/// A World's steps.
pub trait Steps: Send + Sync {
    /// Reads a step.
    fn get(&self, input: StepsGetInput) -> BoxFuture<'_, Result<Step, WorldError>>;

    /// Lists a run's steps.
    fn list(
        &self,
        input: StepsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Step>, WorldError>>;
}

/// A World's event log.
pub trait Events: Send + Sync {
    /// Appends one event. A `run_created`, or a `run_started` that carries
    /// the run's creation, creates its run.
    fn create(&self, input: EventsCreateInput) -> BoxFuture<'_, Result<EventResult, WorldError>>;

    /// Appends events in order, as one fenced write when in-band. Feature `createBatch`.
    fn create_batch(
        &self,
        input: EventsCreateBatchInput,
    ) -> BoxFuture<'_, Result<EventBatchResult, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Err(unsupported("events.createBatch"))))
    }

    /// Reads one event of a run, with its data.
    fn get(&self, input: EventsGetInput) -> BoxFuture<'_, Result<EventResult, WorldError>>;

    /// Lists a run's events, in log order unless the pagination says otherwise.
    fn list(&self, input: EventsListInput) -> BoxFuture<'_, Result<EventListResponse, WorldError>>;

    /// Lists the events of one step, hook or wait of a run.
    fn list_by_correlation_id(
        &self,
        input: EventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Event>, WorldError>>;

    /// Subscribes to a live feed of a run's events after a slot, which a
    /// running delivery reads to learn of events other writers commit
    /// without reading the log again. `None`, the default, when the World
    /// has no feed: readers then read the log.
    fn subscribe(
        &self,
        input: EventsSubscribeInput,
    ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Ok(None)))
    }
}

/// A World's hooks.
pub trait Hooks: Send + Sync {
    /// Reads a hook.
    fn get(&self, input: HooksGetInput) -> BoxFuture<'_, Result<Hook, WorldError>>;

    /// Looks a live hook up by its token.
    fn get_by_token(&self, input: HooksGetByTokenInput) -> BoxFuture<'_, Result<Hook, WorldError>>;

    /// Lists hooks, of every run or of one.
    fn list(
        &self,
        input: HooksListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Hook>, WorldError>>;
}

/// Reads several runs one at a time with [`Runs::get`]: one per ID, in
/// their order, `None` for an ID of no run. It is the default of
/// [`Runs::get_many`], and the fallback of a World whose backend has no
/// batch read.
pub async fn get_runs_each<R: Runs + ?Sized>(
    runs: &R,
    input: RunsGetManyInput,
) -> Result<Vec<Option<Run>>, WorldError> {
    let reads = input.run_ids.into_iter().map(|run_id| {
        runs.get(RunsGetInput {
            run_id,
            resolve_data: input.resolve_data,
        })
    });
    let mut found = Vec::new();
    for read in futures_util::future::join_all(reads).await {
        match read {
            Ok(run) => found.push(Some(run)),
            Err(error) if error.code == WorldErrorCode::NotFound => found.push(None),
            Err(error) => return Err(error),
        }
    }
    Ok(found)
}

impl<W: Storage + ?Sized> Storage for Arc<W> {
    fn runs(&self) -> &dyn Runs {
        (**self).runs()
    }

    fn steps(&self) -> &dyn Steps {
        (**self).steps()
    }

    fn events(&self) -> &dyn Events {
        (**self).events()
    }

    fn hooks(&self) -> &dyn Hooks {
        (**self).hooks()
    }
}

/// The arguments of `runs.waitForTerminalStatus`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunsWaitForTerminalStatusInput {
    /// The run.
    pub run_id: RunId,
    /// The longest the call waits. It returns as soon as the run is
    /// completed, failed or cancelled, and with the run as it then is once
    /// the timeout passes, or earlier when the World can't wait that long.
    pub timeout: Duration,
    /// Whether the run's payloads are read.
    pub resolve_data: ResolveData,
}
