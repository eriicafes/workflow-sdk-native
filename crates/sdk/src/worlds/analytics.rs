//! The analytics namespaces of a World that serves them.

use super::*;

/// Run metadata.
pub trait AnalyticsRuns: Send + Sync {
    /// Reads a run's metadata.
    fn get(&self, input: RunRef) -> BoxFuture<'_, Result<AnalyticsRun, WorldError>>;

    /// Lists runs' metadata, newest first.
    fn list(
        &self,
        input: AnalyticsRunsListInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsRun>, WorldError>>;
}

/// The attribute keys runs carry.
pub trait AnalyticsAttributes: Send + Sync {
    /// Lists the attribute keys runs carry.
    fn list(
        &self,
        input: AnalyticsAttributesListInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsAttributeKey>, WorldError>>;
}

/// Step metadata.
pub trait AnalyticsSteps: Send + Sync {
    /// Reads a step's metadata.
    fn get(&self, input: AnalyticsStepRef) -> BoxFuture<'_, Result<AnalyticsStep, WorldError>>;

    /// Lists a run's steps' metadata.
    fn list(
        &self,
        input: AnalyticsRunScopedInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsStep>, WorldError>>;
}

/// Event metadata.
pub trait AnalyticsEvents: Send + Sync {
    /// Reads an event's metadata.
    fn get(&self, input: AnalyticsEventRef) -> BoxFuture<'_, Result<AnalyticsEvent, WorldError>>;

    /// Reads the metadata of several events of a run, in the order asked.
    fn get_many(
        &self,
        input: AnalyticsEventsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<AnalyticsEvent>, WorldError>>;

    /// Lists a run's events' metadata.
    fn list(
        &self,
        input: AnalyticsEventsListInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsEvent>, WorldError>>;

    /// Lists the metadata of the events of one step, hook or wait of a run.
    fn list_by_correlation_id(
        &self,
        input: AnalyticsEventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsEvent>, WorldError>>;
}

/// Hook metadata.
pub trait AnalyticsHooks: Send + Sync {
    /// Reads a hook's metadata.
    fn get(&self, input: AnalyticsHookRef) -> BoxFuture<'_, Result<AnalyticsHook, WorldError>>;

    /// Lists a run's hooks' metadata.
    fn list(
        &self,
        input: AnalyticsRunScopedInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsHook>, WorldError>>;
}

/// Wait metadata.
pub trait AnalyticsWaits: Send + Sync {
    /// Reads a wait's metadata.
    fn get(&self, input: AnalyticsWaitRef) -> BoxFuture<'_, Result<AnalyticsWait, WorldError>>;

    /// Lists a run's waits' metadata.
    fn list(
        &self,
        input: AnalyticsWaitsListInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsWait>, WorldError>>;
}

/// Run and log metadata, as `@workflow/world`'s `analytics`.
pub trait Analytics: Send + Sync {
    /// Run metadata.
    fn runs(&self) -> &dyn AnalyticsRuns;

    /// The attribute keys runs carry.
    fn attributes(&self) -> &dyn AnalyticsAttributes;

    /// Step metadata.
    fn steps(&self) -> &dyn AnalyticsSteps;

    /// Event metadata.
    fn events(&self) -> &dyn AnalyticsEvents;

    /// Hook metadata.
    fn hooks(&self) -> &dyn AnalyticsHooks;

    /// Wait metadata.
    fn waits(&self) -> &dyn AnalyticsWaits;
}
