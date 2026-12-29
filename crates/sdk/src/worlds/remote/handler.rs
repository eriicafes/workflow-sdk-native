//! The routes an app serves for the World: its flow route and its webhooks.

use std::sync::Arc;

use bytes::Bytes;

use super::RemoteWorld;
use crate::client::queue_prefix;
use crate::handlers::WebhookHandler;
use crate::wire::delivery::{self, has_bearer};
use crate::worlds::{BoundExecutor, BoxFuture, Executor, Runtime};

/// The path, under an app's base URL, of the Workflow SDK's flow route.
pub const FLOW_PATH: &str = "/.well-known/workflow/v1/flow";

/// The largest delivery body [`handler`] reads.
#[cfg(feature = "server")]
const MAX_DELIVERY_BODY: usize = 8 << 20;

/// Decides whether a request to the flow route comes from the server.
pub type Authorize =
    Arc<dyn for<'a> Fn(&'a http::Request<Bytes>) -> BoxFuture<'a, bool> + Send + Sync>;

/// Returns the app's flow route for `world`: it runs each delivery the
/// server pushes through `executor`, and answers as the Workflow SDK's
/// queue handler does. Only requests that carry the token of the World's
/// client are served, and none when it has no token, unless
/// [`QueueHandler::authorize`] decides instead.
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

/// Returns the handler of `world`'s webhooks, which answers on `http`
/// types. Mount it at [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`;
/// the hook token in the URL authorizes a request.
pub fn webhook(world: RemoteWorld) -> WebhookHandler {
    WebhookHandler::new(world)
}

/// Returns the app's workflow routes: [`queue()`] at [`FLOW_PATH`] and
/// [`webhook()`] at [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`.
/// Merge them at the root of the app's base URL.
#[cfg(feature = "server")]
pub fn handler(world: RemoteWorld, executor: impl Executor) -> axum::Router {
    use axum::body::Body;
    use axum::extract::{Request, State};

    async fn flow(State(flow): State<QueueHandler>, request: Request) -> http::Response<Body> {
        match crate::server::buffer(request, MAX_DELIVERY_BODY).await {
            Ok(request) => flow.handle(request).await.map(Body::from),
            Err(response) => response,
        }
    }
    axum::Router::new()
        .route(FLOW_PATH, axum::routing::any(flow))
        .with_state(queue(world.clone(), executor))
        .merge(crate::server::webhooks(world))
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
                .is_some_and(|token| has_bearer(request.headers(), token)),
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
