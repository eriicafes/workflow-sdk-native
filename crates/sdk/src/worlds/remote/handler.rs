//! The routes an app serves for the World: its flow route and its webhooks.

use std::sync::Arc;

use bytes::Bytes;

use super::RemoteWorld;
use crate::client::queue_prefix;
use crate::handlers::WebhookHandler;
use crate::runtime::assert_checked;
use crate::wire::delivery::{self, has_bearer};
use crate::worlds::{BoundExecutor, BoxFuture, Executor, Runtime};

/// Decides whether a request to the flow route comes from the server.
pub type Authorize =
    Arc<dyn for<'a> Fn(&'a http::Request<Bytes>) -> BoxFuture<'a, bool> + Send + Sync>;

/// Returns the app's flow route for `world`: it runs each delivery the
/// server pushes through `executor`, and answers as the Workflow SDK's
/// queue handler does. Only requests that carry the token of the World's
/// client are served, and none when it has no token, unless
/// [`FlowHandler::authorize`] decides instead.
/// A request with a `__health` query parameter is answered as the Workflow
/// SDK's `withHealthCheck` answers, with the server World's spec version,
/// whoever sends it.
///
/// # Panics
///
/// When `executor` is a [`Registry`](crate::Registry) that holds no workflows
/// or steps, and when the World has neither a
/// [`Config::public_url`](super::Config::public_url) nor `WORKFLOW_PUBLIC_URL`,
/// which the URLs of its runs' webhooks are made under.
pub fn flow(world: RemoteWorld, executor: impl Executor) -> FlowHandler {
    assert_checked(&executor);
    assert!(
        world.has_public_url(),
        "remote::Config::public_url or WORKFLOW_PUBLIC_URL is required to execute workflows"
    );
    FlowHandler {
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

/// Returns the app's workflow routes: [`flow()`] at
/// [`FLOW_PATH`](crate::handlers::FLOW_PATH) and [`webhook()`] at
/// [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`. Merge them at the
/// root of the app's base URL.
///
/// # Panics
///
/// As [`flow()`] does.
#[cfg(feature = "server")]
pub fn handler(world: RemoteWorld, executor: impl Executor) -> axum::Router {
    let flow = flow(world.clone(), executor);
    crate::server::app(world, move |request| {
        let flow = flow.clone();
        async move { flow.handle(request).await }
    })
}

/// The app's flow route, which [`flow()`] returns.
#[derive(Clone)]
pub struct FlowHandler {
    token: Option<String>,
    spec_version: u32,
    authorize: Option<Authorize>,
    executor: BoundExecutor,
}

impl FlowHandler {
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
        if request.method() == http::Method::POST {
            let authorized = match &self.authorize {
                Some(authorize) => authorize(&request).await,
                None => self
                    .token
                    .as_deref()
                    .is_some_and(|token| has_bearer(request.headers(), token)),
            };
            if !authorized {
                return delivery::respond(401, &serde_json::json!({ "error": "unauthorized" }));
            }
        }
        delivery::serve(&self.executor, &queue_prefix(), &request).await
    }
}
