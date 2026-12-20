//! [`RemoteExecutor`]: executes a World's deliveries by posting them to an
//! app's flow route.

use std::sync::Arc;

use workflow_native_core::protocol::queue::DeliveryInfo;
use workflow_native_core::protocol::time::Millis;
use workflow_native_core::protocol::worker::DeliveryOutcome;
use workflow_native_world_vercel::queue::{self as vqs, Payload};

use crate::wire::delivery::{MAX_REDELIVERY_SECONDS, encode_sdk, queue_name_of};
use crate::wire::{self};
use crate::world::{BoxFuture, Delivery, Executor, Runtime};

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
/// as a JavaScript app with `@workflow/world-remote` or a
/// [`RemoteWorld`](crate::remote::RemoteWorld).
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

    /// Posts a delivery and reads its outcome from the route's answer.
    async fn post(&self, delivery: Delivery) -> DeliveryOutcome {
        let Delivery { message, lock_tick } = delivery;
        let info = message.delivery.clone().unwrap_or(DeliveryInfo {
            message_id: String::new(),
            attempt: 1,
            delivery_count: 1,
            created_at: None,
        });
        let deployment_id = message.deployment_id.clone();
        let (queue_name, payload) = match lock_tick {
            Some(tick) => (vqs::lock_tick_queue_name(""), Payload::LockTick(tick)),
            None => {
                let mut message = message;
                message.delivery = None;
                (queue_name_of(&message), Payload::Invoke(Box::new(message)))
            }
        };
        let body = wire::json_text(&encode_sdk(payload, &queue_name));
        let url = match self.flow_url.flow_url(&deployment_id) {
            Ok(url) => url,
            Err(error) => {
                return DeliveryOutcome::Retry {
                    message: format!("no flow route for deployment {deployment_id:?}: {error}"),
                };
            }
        };
        let mut request = self
            .http
            .post(url)
            .headers(self.headers.clone())
            .header(http::header::CONTENT_TYPE, "application/json")
            .header("x-vqs-queue-name", &queue_name)
            .header("x-vqs-message-id", &info.message_id)
            .header("x-vqs-message-attempt", info.attempt.max(1).to_string())
            .body(body);
        if info.delivery_count > 0 {
            request = request.header(
                "x-vqs-message-delivery-count",
                info.delivery_count.to_string(),
            );
        }
        if let Some(at) = info.created_at {
            request = request.header("x-vqs-message-created-at", wire::format_iso(at.0));
        }
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                return DeliveryOutcome::Retry {
                    message: format!("the flow route did not answer: {error}"),
                };
            }
        };
        let status = response.status();
        if status == http::StatusCode::UNAUTHORIZED {
            return DeliveryOutcome::Retry {
                message: "the flow route refused the token".into(),
            };
        }
        if !status.is_success() {
            return DeliveryOutcome::Retry {
                message: format!("the flow route answered {status}"),
            };
        }
        let body = response.bytes().await.unwrap_or_default();
        let seconds = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|json| json.get("timeoutSeconds")?.as_f64());
        match seconds {
            Some(seconds) if seconds >= 0.0 => DeliveryOutcome::Redeliver {
                after: Millis((seconds.min(MAX_REDELIVERY_SECONDS as f64) * 1000.0) as u64),
            },
            _ => DeliveryOutcome::Ack,
        }
    }
}

impl Executor for RemoteExecutor {
    /// Posts the delivery to the app. It does not use `runtime`.
    fn execute<'a>(
        &'a self,
        _runtime: &'a Runtime,
        delivery: Delivery,
    ) -> BoxFuture<'a, DeliveryOutcome> {
        Box::pin(self.post(delivery))
    }
}
