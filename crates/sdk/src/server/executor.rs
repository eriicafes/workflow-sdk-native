//! [`RemoteExecutor`]: executes a World's deliveries by posting them to an
//! app's flow route.

use std::sync::Arc;

use workflow_sdk_rs_core::protocol::queue::{QueueHandlerResult, QueueMeta, QueuePayload};

use crate::Error;
use crate::wire::delivery::{MAX_REDELIVERY_SECONDS, encode_message};
use crate::wire::{self};
use crate::worlds::{BoxFuture, Executor, Runtime};

/// The flow route of the app that runs a deployment.
///
/// A [`String`] or `&str` is the same route for every deployment, and a
/// closure `Fn(&str) -> Result<String, String>` builds a deployment's.
pub trait FlowUrl: Send + Sync + 'static {
    /// Returns the flow route of `deployment_id`. An empty `deployment_id`
    /// is a delivery addressed to no deployment, such as one for a run that
    /// recorded none, which normally goes to the latest deployment.
    fn flow_url(&self, deployment_id: &str) -> Result<String, String>;
}

impl FlowUrl for String {
    fn flow_url(&self, _deployment_id: &str) -> Result<String, String> {
        Ok(self.clone())
    }
}

impl FlowUrl for &'static str {
    fn flow_url(&self, _deployment_id: &str) -> Result<String, String> {
        Ok((*self).to_owned())
    }
}

impl<F> FlowUrl for F
where
    F: Fn(&str) -> Result<String, String> + Send + Sync + 'static,
{
    fn flow_url(&self, deployment_id: &str) -> Result<String, String> {
        self(deployment_id)
    }
}

/// Executes each delivery by posting it to an app's flow route, as the
/// Workflow SDK's local queue does, and settles it with the route's
/// answer. It lets a World back an app whose World is a remote World, such
/// as a JavaScript app with `@eriicafes/workflow-world-remote` or a
/// [`RemoteWorld`](crate::worlds::remote::RemoteWorld).
///
/// Each delivery goes to the flow route its [`FlowUrl`] returns for the
/// deployment the delivery is addressed to. A World whose `FlowUrl` routes
/// by deployment declares deployment affinity, as the Local World does
/// with `Config::deployment_affinity`.
#[derive(Clone)]
pub struct RemoteExecutor {
    flow_url: Arc<dyn FlowUrl>,
    token: Option<String>,
    headers: http::HeaderMap,
    http: reqwest::Client,
}

impl RemoteExecutor {
    /// Returns an executor that posts each delivery to the flow route
    /// `flow_url` returns, such as
    /// `https://app.example.com/.well-known/workflow/v1/flow`, with the
    /// bearer `token`, the token the app's World holds.
    pub fn new(flow_url: impl FlowUrl, token: Option<String>) -> Self {
        RemoteExecutor {
            flow_url: Arc::new(flow_url),
            token,
            headers: http::HeaderMap::new(),
            http: reqwest::Client::new(),
        }
    }

    /// Sends `headers` with every delivery, such as the headers a proxy in
    /// front of the app needs. The delivery's own headers take precedence.
    pub fn headers(mut self, headers: http::HeaderMap) -> Self {
        self.headers = headers;
        self
    }

    /// Sends the deliveries with `client`, such as one with a client
    /// certificate.
    pub fn client(mut self, client: reqwest::Client) -> Self {
        self.http = client;
        self
    }

    /// Posts a message and reads the result from the route's answer.
    async fn post(
        &self,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> Result<QueueHandlerResult, Error> {
        let deployment_id = &meta.deployment_id;
        let body = wire::json_text(&encode_message(&message, &meta.queue_name));
        let url = self.flow_url.flow_url(deployment_id).map_err(|error| {
            Error::new(format!(
                "no workflow endpoint for deployment {deployment_id:?}: {error}"
            ))
        })?;
        let mut request = self
            .http
            .post(url)
            .headers(self.headers.clone())
            .header(http::header::CONTENT_TYPE, "application/json")
            .header("x-vqs-queue-name", &meta.queue_name)
            .header("x-vqs-message-id", &meta.message_id)
            .header("x-vqs-message-attempt", meta.attempt.max(1).to_string())
            .body(body);
        if meta.delivery_count > 0 {
            request = request.header(
                "x-vqs-message-delivery-count",
                meta.delivery_count.to_string(),
            );
        }
        if let Some(at) = meta.created_at {
            request = request.header("x-vqs-message-created-at", wire::format_iso(at.0));
        }
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.map_err(|error| {
            Error::new(format!("the workflow endpoint did not answer: {error}"))
        })?;
        let status = response.status();
        if status == http::StatusCode::UNAUTHORIZED {
            return Err(Error::new("the workflow endpoint refused the token"));
        }
        if !status.is_success() {
            return Err(Error::new(format!(
                "the workflow endpoint answered {status}"
            )));
        }
        let body = response.bytes().await.unwrap_or_default();
        let seconds = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|json| json.get("timeoutSeconds")?.as_f64())
            .filter(|seconds| *seconds >= 0.0);
        Ok(QueueHandlerResult {
            timeout_seconds: seconds.map(|seconds| seconds.min(MAX_REDELIVERY_SECONDS as f64)),
        })
    }
}

impl Executor for RemoteExecutor {
    /// Posts the message to the app. It does not use `runtime`.
    fn execute<'a>(
        &'a self,
        _runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
        Box::pin(self.post(message, meta))
    }
}
