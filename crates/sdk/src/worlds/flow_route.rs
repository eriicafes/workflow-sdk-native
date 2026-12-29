//! The flow route of the Local and Postgres Worlds, which they post
//! deliveries to when they execute none in process, and the queue key that
//! authorizes the deliveries, as the Workflow SDK's `queue-auth` does.

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;

use super::{BoundExecutor, env};
use crate::wire::{delivery, same};

/// The header that carries the app's queue key.
pub(crate) const AUTH_HEADER: &str = "x-workflow-auth";

/// Reports whether a presented queue key is the app's.
type Verify = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// The app's flow route, which the World's `flow` returns. Clones share it.
#[derive(Clone)]
pub struct FlowHandler {
    executor: BoundExecutor,
    spec_version: u32,
    queue_prefix: String,
    /// `None` serves every delivery.
    verify: Option<Verify>,
}

impl FlowHandler {
    /// The flow route of the queues under `queue_prefix`, which serves the
    /// deliveries whose queue key `verify` accepts, or every delivery with
    /// `WORKFLOW_QUEUE_AUTH=off`.
    pub(crate) fn new(
        executor: BoundExecutor,
        spec_version: u32,
        queue_prefix: String,
        verify: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Self {
        let off =
            env::var("WORKFLOW_QUEUE_AUTH").is_some_and(|value| value.eq_ignore_ascii_case("off"));
        FlowHandler {
            executor,
            spec_version,
            queue_prefix,
            verify: (!off).then(|| Arc::new(verify) as Verify),
        }
    }

    /// Handles a request to the flow route.
    pub async fn handle(&self, request: http::Request<Bytes>) -> http::Response<Bytes> {
        if let Some(response) = crate::health::answer(&request, self.spec_version) {
            return response;
        }
        if request.method() == http::Method::POST
            && let Some(verify) = &self.verify
        {
            let key = request.headers().get(AUTH_HEADER);
            if !verify(key.and_then(|key| key.to_str().ok()).unwrap_or_default()) {
                let mut response = delivery::respond(
                    401,
                    &serde_json::json!({
                        "error": "Unauthorized queue delivery",
                        "code": "QUEUE_AUTH_REFUSED",
                    }),
                );
                response.headers_mut().insert(
                    "x-workflow-auth-refused",
                    http::HeaderValue::from_static("1"),
                );
                return response;
            }
        }
        delivery::serve(&self.executor, &self.queue_prefix, &request).await
    }
}

/// A new queue key: 32 random bytes in base64url.
pub(crate) fn new_key() -> String {
    let mut key = [0u8; 32];
    getrandom::fill(&mut key).expect("the system gives random bytes");
    URL_SAFE_NO_PAD.encode(key)
}

/// Reports whether `presented` is `key`. An empty key matches nothing.
pub(crate) fn same_key(presented: &str, key: &str) -> bool {
    !key.is_empty() && same(presented, key)
}

/// The client deliveries are posted with, which uses no proxy, as the
/// Workflow SDK's.
pub(crate) fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("the HTTP client builds")
}
