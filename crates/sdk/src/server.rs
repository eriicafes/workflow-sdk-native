//! Serves an app's workflow routes with axum: a World's webhooks, and the flow
//! route its `handler` adds.
//!
//! [`remote::serve`](crate::worlds::remote::serve) serves the World itself
//! to other processes.

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::Response;
use axum::routing::any;
use bytes::Bytes;

pub use crate::handlers::{FLOW_PATH, WEBHOOK_PATH};

use crate::handlers::{MAX_WEBHOOK_BODY, WebhookHandler};
use crate::worlds::World;

/// Returns the route that serves the requests of `world`'s webhooks at
/// [`WEBHOOK_PATH`]`{token}`, where the Workflow SDK makes their URLs.
/// Merge it at the root of the app's base URL. The hook token in the URL
/// authorizes a request.
pub fn webhooks(world: impl World) -> Router {
    Router::new()
        .route(
            &format!("{WEBHOOK_PATH}{{token}}"),
            any(
                |State(webhook): State<WebhookHandler>, request: Request| async move {
                    match buffer(request, MAX_WEBHOOK_BODY).await {
                        Ok(request) => webhook.handle(request).await.map(Body::from),
                        Err(response) => response,
                    }
                },
            ),
        )
        .with_state(WebhookHandler::new(world))
}

/// Returns the routes of an app whose flow route `flow` handles: the flow
/// route and the webhooks of `world`.
#[cfg(any(feature = "remote", feature = "local", feature = "postgres"))]
pub(crate) fn app<F, R>(world: impl World, flow: F) -> Router
where
    F: Fn(http::Request<Bytes>) -> R + Clone + Send + Sync + 'static,
    R: Future<Output = http::Response<Bytes>> + Send,
{
    /// The largest delivery body the flow route reads.
    const MAX_DELIVERY_BODY: usize = 8 << 20;

    Router::new()
        .route(
            FLOW_PATH,
            any(move |request: Request| async move {
                match buffer(request, MAX_DELIVERY_BODY).await {
                    Ok(request) => flow(request).await.map(Body::from),
                    Err(response) => response,
                }
            }),
        )
        .merge(webhooks(world))
}

/// Reads a request's body, at most `limit` bytes.
pub(crate) async fn buffer(
    request: Request,
    limit: usize,
) -> Result<http::Request<Bytes>, Response> {
    let (parts, body) = request.into_parts();
    match axum::body::to_bytes(body, limit).await {
        Ok(body) => Ok(http::Request::from_parts(parts, body)),
        Err(_) => Err(Response::builder()
            .status(http::StatusCode::PAYLOAD_TOO_LARGE)
            .body(Body::from("request body is too large"))
            .expect("a valid response")),
    }
}
