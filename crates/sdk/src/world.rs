//! The backend runs are recorded in.
//!
//! A [`World`] answers the [`WorldCall`]s the core makes while it executes
//! a delivery, the [`ClientCall`]s tools and clients make to inspect runs,
//! and, for a World with a queue in this process, hands over the messages it
//! delivers.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub use workflow_native_core::protocol::client::{ClientCall, ClientFeatures, ClientResult};
pub use workflow_native_core::protocol::entities::{Hook, Run};
pub use workflow_native_core::protocol::queue::{LockTickMessage, QueueMessage};
pub use workflow_native_core::protocol::worker::DeliveryOutcome;
pub use workflow_native_core::protocol::world::{
    Capabilities, WorldCall, WorldError, WorldErrorCode, WorldResult,
};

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
    /// [`client_features`](World::client_features) names, and analytics. A
    /// call the World does not serve fails with
    /// [`WorldErrorCode::Unimplemented`].
    fn client_call(&self, call: ClientCall) -> BoxFuture<'_, Result<ClientResult, WorldError>>;

    /// The optional client calls the World serves. None by default.
    fn client_features(&self) -> ClientFeatures {
        ClientFeatures::default()
    }

    /// Looks a live hook up by its token.
    fn hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Hook, WorldError>>;

    /// Waits for the next message the World's queue delivers to this
    /// process, or `None` once it delivers no more. A World whose queue
    /// pushes messages over HTTP, such as Vercel's, delivers none here.
    fn receive(&self) -> BoxFuture<'_, Option<Received>> {
        Box::pin(std::future::pending())
    }
}

/// A message a World's queue delivered.
pub struct Received {
    /// The message, with its [`delivery`](QueueMessage::delivery) facts.
    pub message: QueueMessage,
    /// The lock tick the message runs, which belongs to no run.
    pub lock_tick: Option<LockTickMessage>,
    /// Settles the message with the delivery's outcome: acknowledges it,
    /// delivers it again or retries it.
    pub settle: Box<dyn FnOnce(DeliveryOutcome) + Send>,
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

    fn client_features(&self) -> ClientFeatures {
        (**self).client_features()
    }

    fn hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Hook, WorldError>> {
        (**self).hook_by_token(token)
    }

    fn receive(&self) -> BoxFuture<'_, Option<Received>> {
        (**self).receive()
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
