//! The World trait and its storage namespaces.

use super::*;

/// A World: runs, their event logs, hooks and streams, and a queue.
pub trait World: Send + Sync + 'static {
    /// What the World supports, which the core reads.
    fn capabilities(&self) -> Capabilities;

    /// What else the World serves beyond its capabilities, such as batch
    /// writes and analytics. None by default.
    fn features(&self) -> Features {
        Features::default()
    }

    /// The spec version of the runs the World creates. By default the
    /// version its capabilities allow, as the Workflow SDK's
    /// `mintedSpecVersion` picks it.
    fn spec_version(&self) -> u32 {
        self.capabilities().minted_spec_version()
    }

    /// The deployment this process runs, when the World has deployments.
    fn deployment_id(&self) -> String {
        String::new()
    }

    /// The environment the World writes in, such as Vercel's `production`,
    /// when it has environments.
    fn environment(&self) -> String {
        String::new()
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
    fn tag_run_id(&self, id: String, region: &str) -> String {
        let _ = region;
        id
    }

    /// The World's runs.
    fn runs(&self) -> &dyn Runs;

    /// The World's steps.
    fn steps(&self) -> &dyn Steps;

    /// The World's event logs.
    fn events(&self) -> &dyn Events;

    /// The World's hooks.
    fn hooks(&self) -> &dyn Hooks;

    /// The World's streams.
    fn streams(&self) -> &dyn Streams;

    /// Queues one message.
    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>>;

    /// Queues messages on one queue; each succeeds or fails on its own. By
    /// default it queues them one at a time.
    fn queue_batch(
        &self,
        input: QueueBatchInput,
    ) -> BoxFuture<'_, Result<QueueBatchResult, WorldError>> {
        Box::pin(async move { Ok(queue_each(self, input).await) })
    }

    /// The lock tick method, on a World that declares `lockTicks`.
    fn locks(&self) -> Option<&dyn Locks> {
        None
    }

    /// Run and log metadata, on a World with the `analytics` feature.
    fn analytics(&self) -> Option<&dyn Analytics> {
        None
    }
}

impl<W: World + ?Sized> World for Arc<W> {
    fn capabilities(&self) -> Capabilities {
        (**self).capabilities()
    }

    fn features(&self) -> Features {
        (**self).features()
    }

    fn spec_version(&self) -> u32 {
        (**self).spec_version()
    }

    fn deployment_id(&self) -> String {
        (**self).deployment_id()
    }

    fn environment(&self) -> String {
        (**self).environment()
    }

    fn resolve_latest_deployment_id(&self) -> Option<BoxFuture<'_, Result<String, WorldError>>> {
        (**self).resolve_latest_deployment_id()
    }

    fn create_run_id<'a>(&'a self, region: &'a str) -> BoxFuture<'a, Result<String, WorldError>> {
        (**self).create_run_id(region)
    }

    fn tag_run_id(&self, id: String, region: &str) -> String {
        (**self).tag_run_id(id, region)
    }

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

    fn streams(&self) -> &dyn Streams {
        (**self).streams()
    }

    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
        (**self).queue(input)
    }

    fn queue_batch(
        &self,
        input: QueueBatchInput,
    ) -> BoxFuture<'_, Result<QueueBatchResult, WorldError>> {
        (**self).queue_batch(input)
    }

    fn locks(&self) -> Option<&dyn Locks> {
        (**self).locks()
    }

    fn analytics(&self) -> Option<&dyn Analytics> {
        (**self).analytics()
    }
}

/// A World's runs.
pub trait Runs: Send + Sync {
    /// Reads a run.
    fn get(&self, input: RunsGetInput) -> BoxFuture<'_, Result<Run, WorldError>>;

    /// Lists runs, newest first unless the pagination says otherwise.
    fn list(&self, input: RunsListInput) -> BoxFuture<'_, Result<Page<Run>, WorldError>>;

    /// Resolves the 32-byte key the run's payloads are encrypted with, or `None` when they are not encrypted.
    fn get_encryption_key(
        &self,
        input: RunsGetEncryptionKeyInput,
    ) -> BoxFuture<'_, Result<Option<Payload>, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Ok(None)))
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
    ) -> BoxFuture<'_, Result<DeleteDataResult, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Err(unsupported("runs.deleteDataMany"))))
    }
}

/// A World's steps.
pub trait Steps: Send + Sync {
    /// Reads a step.
    fn get(&self, input: StepsGetInput) -> BoxFuture<'_, Result<Step, WorldError>>;

    /// Lists a run's steps.
    fn list(&self, input: StepsListInput) -> BoxFuture<'_, Result<Page<Step>, WorldError>>;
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
    fn list(&self, input: EventsListInput) -> BoxFuture<'_, Result<EventsPage, WorldError>>;

    /// Lists the events of one step, hook or wait of a run.
    fn list_by_correlation_id(
        &self,
        input: EventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<Page<Event>, WorldError>>;
}

/// A World's hooks.
pub trait Hooks: Send + Sync {
    /// Reads a hook.
    fn get(&self, input: HooksGetInput) -> BoxFuture<'_, Result<Hook, WorldError>>;

    /// Looks a live hook up by its token.
    fn get_by_token(&self, input: HooksGetByTokenInput) -> BoxFuture<'_, Result<Hook, WorldError>>;

    /// Lists hooks, of every run or of one.
    fn list(&self, input: HooksListInput) -> BoxFuture<'_, Result<Page<Hook>, WorldError>>;
}
