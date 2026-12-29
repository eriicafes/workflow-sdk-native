//! The World trait, the SDK interfaces it extends and its storage
//! namespaces.

use std::time::Duration;

use super::*;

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

/// A World's queue, the Workflow SDK's `Queue` interface.
pub trait Queue: Send + Sync {
    /// The deployment this process runs, when the World has deployments, as
    /// the Workflow SDK's `getDeploymentId()`.
    fn get_deployment_id(&self) -> String {
        String::new()
    }

    /// Queues one message.
    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>>;

    /// Queues messages on one queue; each succeeds or fails on its own. By
    /// default it queues them one at a time.
    fn queue_batch(
        &self,
        input: QueueBatchInput,
    ) -> BoxFuture<'_, Result<Vec<QueueBatchResult>, WorldError>> {
        Box::pin(async move { Ok(queue_each(self, input).await) })
    }
}

/// A World's streams, the Workflow SDK's `Streamer` interface.
pub trait Streamer: Send + Sync {
    /// The World's streams.
    fn streams(&self) -> &dyn Streams;
}

/// A World: runs, their event logs, hooks and streams, and a queue. It is
/// the Workflow SDK's `World`, which extends [`Storage`], [`Queue`] and
/// [`Streamer`].
pub trait World: Storage + Queue + Streamer + 'static {
    /// What the World supports, which the core reads.
    fn capabilities(&self) -> WorldCapabilities;

    /// What else the World serves beyond its capabilities, such as batch
    /// writes and analytics. None by default. `get_many`, `cancel_many` and
    /// `events_feed` are set exactly when the World overrides
    /// [`Runs::get_many`], [`Runs::cancel_many`] and [`Events::subscribe`]
    /// and serves them, which callers and the World Remote server choose
    /// by.
    fn features(&self) -> Features {
        Features::default()
    }

    /// The World's Store, when the core decides its writes: a delivery's
    /// writes are then read and committed on it ([`Store`]). `None` by
    /// default, for a World that serves its own writes.
    fn store(&self) -> Option<&dyn Store> {
        None
    }

    /// The spec version of the runs the World creates. By default the
    /// version its capabilities allow, as the Workflow SDK's
    /// `mintedSpecVersion` picks it.
    fn spec_version(&self) -> u32 {
        self.capabilities().minted_spec_version()
    }

    /// The environment the World writes in, such as Vercel's `production`,
    /// when it has environments, as the Workflow SDK's `getEnvironment()`.
    fn get_environment(&self) -> String {
        String::new()
    }

    /// The app's base URL: its absolute public URL, its origin and any base
    /// path, without a trailing slash, which webhook URLs and a workflow's
    /// metadata are made under. By default [`default_base_url`]'s.
    fn base_url(&self) -> String {
        default_base_url()
    }

    /// Takes what the platform sends the World with each request to the app,
    /// from the request's `headers`, as the World's handlers do before they
    /// answer. Nothing by default. The Vercel World takes its OIDC token.
    #[cfg(feature = "handlers")]
    fn use_request(&self, headers: &http::HeaderMap) {
        let _ = headers;
    }

    /// Starts the World's background work, such as its queue's workers, as
    /// the Workflow SDK's `World.start` does. Nothing by default.
    fn start(&self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    /// Releases what the World holds, such as its workers, connection pools
    /// and listeners, once its work in flight is done, as the Workflow
    /// SDK's `World.close` does. The World is not used after. Nothing by
    /// default.
    fn close(&self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    /// Resolves the 32-byte key the run's payloads are encrypted with, or `None` when they are not encrypted.
    fn get_encryption_key_for_run(
        &self,
        input: RunsGetEncryptionKeyInput,
    ) -> BoxFuture<'_, Result<Option<Payload>, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Ok(None)))
    }

    /// Resolves the newest deployment in the same environment as the
    /// current one, which [`DeploymentId::Latest`](crate::DeploymentId::Latest)
    /// starts runs on. `None` on a World without atomic deployments, where
    /// such runs start on the current deployment.
    fn resolve_latest_deployment_id(&self) -> Option<BoxFuture<'_, Result<String, WorldError>>> {
        None
    }

    /// Returns the ID of a new run: `wrun_` and a ULID, unless the World
    /// mints its own, such as Vercel's, which tags it with `region`, one of
    /// its regions, or with its own region when `region` is empty or not
    /// one, and the Remote World, which asks its server when the server's
    /// World does. Other Worlds ignore `region`.
    fn create_run_id<'a>(&'a self, region: &'a str) -> BoxFuture<'a, Result<String, WorldError>> {
        let _ = region;
        Box::pin(std::future::ready(Ok(format!(
            "wrun_{}",
            crate::client::ulid()
        ))))
    }

    /// Returns `id`, a run ID a run's creator derived, tagged with
    /// `region` as the World tags the IDs it mints, or with its own region
    /// when `region` is empty or not one. Tagging is deterministic, so a
    /// child run's ID derived from its start step stays the same across
    /// attempts. Worlds whose IDs carry no region return `id`.
    fn tag_run_id<'a>(
        &'a self,
        id: String,
        region: &'a str,
    ) -> BoxFuture<'a, Result<String, WorldError>> {
        let _ = region;
        Box::pin(std::future::ready(Ok(id)))
    }

    /// The lock tick method, on a World that declares `lockTicks`.
    fn locks(&self) -> Option<&dyn WorldLocks> {
        None
    }

    /// Run and log metadata, on a World with the `analytics` feature.
    fn analytics(&self) -> Option<&dyn Analytics> {
        None
    }

    /// Called just before a step attempt's code starts, in the task of the
    /// delivery that runs it, as the Workflow SDK's
    /// `telemetry.recordStepExecution` is, so a World can tie the step to
    /// the platform invocation running it. It must not block. Nothing by
    /// default.
    fn record_step_execution(&self, step_id: &str) {
        let _ = step_id;
    }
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

impl<W: Queue + ?Sized> Queue for Arc<W> {
    fn get_deployment_id(&self) -> String {
        (**self).get_deployment_id()
    }

    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
        (**self).queue(input)
    }

    fn queue_batch(
        &self,
        input: QueueBatchInput,
    ) -> BoxFuture<'_, Result<Vec<QueueBatchResult>, WorldError>> {
        (**self).queue_batch(input)
    }
}

impl<W: Streamer + ?Sized> Streamer for Arc<W> {
    fn streams(&self) -> &dyn Streams {
        (**self).streams()
    }
}

impl<W: World + ?Sized> World for Arc<W> {
    fn capabilities(&self) -> WorldCapabilities {
        (**self).capabilities()
    }

    fn features(&self) -> Features {
        (**self).features()
    }

    fn spec_version(&self) -> u32 {
        (**self).spec_version()
    }

    fn get_environment(&self) -> String {
        (**self).get_environment()
    }

    fn base_url(&self) -> String {
        (**self).base_url()
    }

    #[cfg(feature = "handlers")]
    fn use_request(&self, headers: &http::HeaderMap) {
        (**self).use_request(headers)
    }

    fn start(&self) -> BoxFuture<'_, Result<(), WorldError>> {
        (**self).start()
    }

    fn close(&self) -> BoxFuture<'_, Result<(), WorldError>> {
        (**self).close()
    }

    fn get_encryption_key_for_run(
        &self,
        input: RunsGetEncryptionKeyInput,
    ) -> BoxFuture<'_, Result<Option<Payload>, WorldError>> {
        (**self).get_encryption_key_for_run(input)
    }

    fn resolve_latest_deployment_id(&self) -> Option<BoxFuture<'_, Result<String, WorldError>>> {
        (**self).resolve_latest_deployment_id()
    }

    fn create_run_id<'a>(&'a self, region: &'a str) -> BoxFuture<'a, Result<String, WorldError>> {
        (**self).create_run_id(region)
    }

    fn tag_run_id<'a>(
        &'a self,
        id: String,
        region: &'a str,
    ) -> BoxFuture<'a, Result<String, WorldError>> {
        (**self).tag_run_id(id, region)
    }

    fn locks(&self) -> Option<&dyn WorldLocks> {
        (**self).locks()
    }

    fn analytics(&self) -> Option<&dyn Analytics> {
        (**self).analytics()
    }

    fn record_step_execution(&self, step_id: &str) {
        (**self).record_step_execution(step_id)
    }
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
