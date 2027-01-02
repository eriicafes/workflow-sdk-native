//! The World trait, the SDK interfaces it extends and its storage
//! namespaces.

use super::*;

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

    /// The World's transactions, when the SDK decides its writes: a
    /// delivery's writes are then read and committed in them
    /// ([`Transactions`]). `None` by default, for a World that serves its
    /// own writes.
    fn transactions(&self) -> Option<&dyn Transactions> {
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

    /// The app's absolute public URL, its origin and any base
    /// path, without a trailing slash, which webhook URLs and a workflow's
    /// metadata are made under. By default [`default_public_url`]'s.
    fn public_url(&self) -> String {
        default_public_url()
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

    fn public_url(&self) -> String {
        (**self).public_url()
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

    fn transactions(&self) -> Option<&dyn Transactions> {
        (**self).transactions()
    }

    fn record_step_execution(&self, step_id: &str) {
        (**self).record_step_execution(step_id)
    }
}
