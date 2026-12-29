//! The webhook handler every World serves, on `http` types so any framework
//! serves it: [`WebhookHandler`] answers webhook requests at the Workflow
//! SDK's app route. Each World returns it from its `webhook` function.
//! The
//! World Remote RPC is served by [`rpc::Server`](crate::rpc::Server).

pub(crate) mod webhook;

use bytes::Bytes;

use crate::client::Client;
use crate::worlds::World;

pub use crate::webhook::WEBHOOK_PATH;

/// The path, under an app's base URL, of the Workflow SDK's flow route, which
/// a World's `flow` handles.
pub const FLOW_PATH: &str = "/.well-known/workflow/v1/flow";

/// The largest webhook request body, which a framework should read at
/// most.
pub const MAX_WEBHOOK_BODY: usize = webhook::MAX_BODY;

/// Answers the requests of a World's webhooks at
/// [`WEBHOOK_PATH`]`{token}`, any method, where the Workflow SDK makes
/// their URLs. The token is read from the end of the request's path, under
/// any prefix, and authorizes the request. Clones share it.
#[derive(Clone)]
pub struct WebhookHandler {
    client: Client,
}

impl WebhookHandler {
    /// Returns the webhook handler of `world`.
    pub fn new(world: impl World) -> Self {
        WebhookHandler {
            client: Client::new(world),
        }
    }

    /// Answers a webhook request: resumes the webhook that holds the token
    /// with the request, and answers as its metadata says: 202 Accepted,
    /// its static `Response`, or the `Response` a step writes. It answers
    /// 404 when no active webhook holds the token and 413 for a body over
    /// [`MAX_WEBHOOK_BODY`].
    pub async fn handle(&self, request: http::Request<Bytes>) -> http::Response<Bytes> {
        self.client.world.use_request(request.headers());
        webhook::handle(&self.client, request).await
    }
}
