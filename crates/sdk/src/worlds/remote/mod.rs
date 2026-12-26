//! World Remote client: a World another process serves over HTTP, as
//! [`server::handler`](crate::server::handler) or any World Remote server
//! does.
//!
//! An app that cannot hold the World's credentials or libraries uses it
//! through [`RemoteWorld`]. A server that pushes the World's deliveries to
//! the app, such as with a [`RemoteExecutor`](crate::server::RemoteExecutor),
//! posts them to the app's flow route, which [`queue()`] serves:
//!
//! ```ignore
//! let world = workflow::worlds::remote::RemoteWorld::from_env().await?;
//! let flow = workflow::worlds::remote::queue(world.clone(), workflow::Registry::registered());
//! // POST /.well-known/workflow/v1/flow
//! let response = flow.handle(request).await;
//! ```

mod client;
mod feed;

use std::sync::Arc;

use bytes::Bytes;

pub use client::{Config, RemoteWorld};
#[cfg(all(test, feature = "server"))]
pub(crate) use client::{End, StreamRead};
#[cfg(all(test, feature = "server"))]
pub(crate) use feed::FeedRead;

use crate::client::queue_prefix;
use crate::wire::delivery::{self, has_bearer};
use crate::worlds::{BoundExecutor, BoxFuture, Executor, Runtime};

/// Decides whether a request to the flow route comes from the server.
pub type Authorize =
    Arc<dyn for<'a> Fn(&'a http::Request<Bytes>) -> BoxFuture<'a, bool> + Send + Sync>;

/// Returns the app's flow route for `world`: it runs each delivery the
/// server pushes through `executor`, and answers as the Workflow SDK's
/// queue handler does. When the World has a token, only requests that
/// carry it are served, unless [`QueueHandler::authorize`] decides instead.
/// A request with a `__health` query parameter is answered as the Workflow
/// SDK's `withHealthCheck` answers, with the server World's spec version,
/// whoever sends it.
pub fn queue(world: RemoteWorld, executor: impl Executor) -> QueueHandler {
    QueueHandler {
        token: world.token().map(str::to_owned),
        spec_version: world.spec_version(),
        authorize: None,
        executor: BoundExecutor::new(executor, Runtime::new(world)),
    }
}

/// The app's flow route, which [`queue()`] returns.
#[derive(Clone)]
pub struct QueueHandler {
    token: Option<String>,
    spec_version: u32,
    authorize: Option<Authorize>,
    executor: BoundExecutor,
}

impl QueueHandler {
    /// Returns the handler with `authorize` deciding which requests are
    /// served, in place of the World's token. A request it refuses is
    /// answered with 401.
    pub fn authorize<F>(mut self, authorize: F) -> Self
    where
        F: for<'a> Fn(&'a http::Request<Bytes>) -> BoxFuture<'a, bool> + Send + Sync + 'static,
    {
        self.authorize = Some(Arc::new(authorize));
        self
    }

    /// Handles a request to the flow route.
    pub async fn handle(&self, request: http::Request<Bytes>) -> http::Response<Bytes> {
        if let Some(response) = crate::health::answer(&request, self.spec_version) {
            return response;
        }
        if request.method() != http::Method::POST {
            return refuse(405, "method not allowed");
        }
        let authorized = match &self.authorize {
            Some(authorize) => authorize(&request).await,
            None => self
                .token
                .as_deref()
                .is_none_or(|token| has_bearer(request.headers(), token)),
        };
        if !authorized {
            return refuse(401, "unauthorized");
        }
        let flow = match delivery::read_delivery(&queue_prefix(), &request) {
            Ok(flow) => flow,
            Err((status, error)) => return refuse(status, &error),
        };
        let result = delivery::run_delivery(&self.executor, flow).await;
        let (status, body) = delivery::outcome_response(&result);
        delivery::respond(status, &body)
    }
}

fn refuse(status: u16, error: &str) -> http::Response<Bytes> {
    delivery::respond(status, &serde_json::json!({ "error": error }))
}
