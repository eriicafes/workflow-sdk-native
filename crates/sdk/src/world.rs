//! The backend runs are recorded in.
//!
//! A [`World`] answers the [`WorldCall`]s the core makes while it executes
//! a delivery and the [`ClientCall`]s tools and clients make to inspect
//! runs. Its queue hands each delivery to an [`Executor`], bound to a
//! [`Runtime`] of the World.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub use workflow_native_core::protocol::client::{ClientCall, ClientResult};
pub use workflow_native_core::protocol::entities::{Hook, Run};
pub use workflow_native_core::protocol::queue::{
    HealthCheckPayload, LockTickPayload, QueueBatchInput, QueueBatchItem, QueueHandlerResult,
    QueueInput, QueueMeta, QueueOptions, QueuePayload, QueueResult, WorkflowInvokePayload,
};
pub use workflow_native_core::protocol::world::{
    Capabilities, Features, WorldCall, WorldError, WorldErrorCode, WorldResult,
};

pub use crate::runtime::{BoundExecutor, Executor, Runtime};

/// A boxed future a [`World`] returns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A World: event storage, a queue and streams.
pub trait World: Send + Sync + 'static {
    /// What the World supports, which the core reads.
    fn capabilities(&self) -> Capabilities;

    /// The deployment this process runs, when the World has deployments.
    fn deployment_id(&self) -> String {
        String::new()
    }

    /// The environment the World writes in, such as Vercel's `production`,
    /// when it has environments.
    fn environment(&self) -> String {
        String::new()
    }

    /// Returns the ID of a new run: `wrun_` and a ULID, unless the World
    /// mints its own.
    fn create_run_id(&self) -> String {
        format!("wrun_{}", crate::client::ulid())
    }

    /// Makes a call.
    fn call(&self, call: WorldCall) -> BoxFuture<'_, Result<WorldResult, WorldError>>;

    /// Makes a call a tool or client makes: listing runs, steps, events
    /// and hooks, reading streams, the optional calls
    /// [`features`](World::features) names, and analytics. A
    /// call the World does not serve fails with
    /// [`WorldErrorCode::Unimplemented`].
    fn client_call(&self, call: ClientCall) -> BoxFuture<'_, Result<ClientResult, WorldError>>;

    /// What else the World serves beyond its capabilities, such as batch
    /// writes and analytics. None by default.
    fn features(&self) -> Features {
        Features::default()
    }

    /// Looks a live hook up by its token.
    fn hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Hook, WorldError>>;
}

impl<W: World + ?Sized> World for Arc<W> {
    fn capabilities(&self) -> Capabilities {
        (**self).capabilities()
    }

    fn deployment_id(&self) -> String {
        (**self).deployment_id()
    }

    fn environment(&self) -> String {
        (**self).environment()
    }

    fn create_run_id(&self) -> String {
        (**self).create_run_id()
    }

    fn call(&self, call: WorldCall) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        (**self).call(call)
    }

    fn client_call(&self, call: ClientCall) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        (**self).client_call(call)
    }

    fn features(&self) -> Features {
        (**self).features()
    }

    fn hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Hook, WorldError>> {
        (**self).hook_by_token(token)
    }
}

/// Returns the error a World answers a call it does not serve with.
pub fn unsupported(method: &str) -> WorldError {
    WorldError {
        sentinel: "unsupported".into(),
        ..world_error(
            WorldErrorCode::Unimplemented,
            format!("{method} is not supported by this World"),
        )
    }
}

/// Returns a World error of `code`.
pub fn world_error(code: WorldErrorCode, message: impl Into<String>) -> WorldError {
    WorldError {
        code,
        message: message.into(),
        sentinel: String::new(),
        conflicting_run_id: None,
        retry_after: None,
        step_id: None,
        name: None,
        retry_at: None,
        lock_tick: None,
        lock_handoffs: Vec::new(),
    }
}
