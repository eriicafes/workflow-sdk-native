//! Vercel Queues, the World's queue, as `@workflow/world-vercel` (`queue.ts`)
//! and `@vercel/queue` use it.
//!
//! Every message of a workflow's runs, orchestrator and step alike, goes to
//! the workflow's queue (`__wkf_workflow_<name>`), whose topic Vercel pushes
//! to the flow route ([`FLOW_ROUTE`]) of the deployment the message is
//! addressed to. A message's body is the CBOR of an [`Envelope`]: the
//! payload (a run's message, a lock tick or a health check), the queue it
//! was sent to and the deployment it was addressed to.
//!
//! [`Queue`] builds the requests of sends and of a delivery's lease, and
//! the `read_*` functions read their answers. [`read_push`] reads a pushed
//! delivery.

use ciborium::value::Value;
use workflow_native_protocol::ids::RunId;
use workflow_native_protocol::queue::{LockTickMessage, QueueMessage, QueueResult};
use workflow_native_protocol::time::{Millis, Timestamp};
use workflow_native_protocol::world::WorldError;

use crate::time::{format_iso, parse_http_date, parse_iso};
use crate::wire::{self, field, normalize, set_field, take_field, uint};
use crate::{Method, Request, Response, component, errors, find, run_id};

/// The route Vercel pushes the World's messages to.
pub const FLOW_ROUTE: &str = "/.well-known/workflow/v1/flow";

/// The consumer group the SDK's queue trigger subscribes with.
pub const CONSUMER_GROUP: &str = "default";

/// The largest message body Vercel Queues takes.
pub const MAX_PAYLOAD_BYTES: usize = 1 << 20;

/// The most messages one batch send carries.
pub const MAX_BATCH: usize = 100;

/// The visibility timeout a delivery holds its message for, and renews
/// while it runs.
pub const LEASE_SECONDS: u64 = 300;

/// The longest visibility timeout Vercel Queues honors for one redelivery.
pub const MAX_VISIBILITY_SECONDS: u64 = 900;

/// How often a delivery runs again for messages coalesced into it before it
/// hands its message off.
pub const MAX_COALESCED_RERUNS: u32 = 32;

/// The longest delay of a message sent without a retention: an hour short
/// of Vercel's default retention of 24 hours.
pub const MAX_DELAY_SECONDS: u64 = 23 * 60 * 60;

/// The run spec version from which a run has one orchestrator at a time.
const SPEC_VERSION_SINGLE_ORCHESTRATOR: u32 = crate::SPEC_VERSION_SINGLE_ORCHESTRATOR;

const DEFAULT_RETENTION_SECONDS: u64 = 24 * 60 * 60;
const MIN_RETENTION_SECONDS: u64 = 60;
const MAX_RETENTION_SECONDS: u64 = 7 * 24 * 60 * 60;
const RETENTION_DELAY_BUFFER_SECONDS: u64 = 60 * 60;
const ROTATION_EXPIRY_MARGIN_SECONDS: i64 = 4 * 60 * 60;
const MAX_HANDOFFS: u32 = 10_000;
const ROTATION_HANDOFF_MARGIN: u32 = 100;
/// The delay of the message a rotation sends, past the acknowledgment of
/// the one it replaces.
pub const ROTATION_DELAY_SECONDS: u64 = 1;
const LOCK_TICK_QUEUE_ID: &str = "$lock-ticks";
const CONTENT_TYPE: &str = "application/cbor";

/// The queue of a workflow's messages: `__wkf_workflow_<name>`, or
/// `__<namespace>_wkf_workflow_<name>` in a namespace.
pub fn queue_name(workflow_name: &str, namespace: &str) -> String {
    format!("{}{workflow_name}", prefix(namespace))
}

/// The queue of lock tick messages.
pub fn lock_tick_queue_name(namespace: &str) -> String {
    queue_name(LOCK_TICK_QUEUE_ID, namespace)
}

/// The workflow of a flow queue's name, or `None` for a name that is not a
/// flow queue's or is the lock tick queue.
pub fn workflow_name(queue_name: &str) -> Option<&str> {
    let rest = queue_name.strip_prefix("__")?;
    let name = match rest.strip_prefix("wkf_workflow_") {
        Some(name) => name,
        None => {
            let (namespace, rest) = rest.split_once('_')?;
            let mut chars = namespace.chars();
            let valid = chars.next().is_some_and(|c| c.is_ascii_lowercase())
                && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
            if !valid {
                return None;
            }
            rest.strip_prefix("wkf_workflow_")?
        }
    };
    (!name.is_empty() && name != LOCK_TICK_QUEUE_ID).then_some(name)
}

/// Whether a queue name is a flow queue's, the lock tick queue included.
pub fn is_flow_queue(queue_name: &str) -> bool {
    workflow_name(queue_name).is_some() || is_lock_tick_queue(queue_name)
}

/// Whether a queue name is the lock tick queue's.
pub fn is_lock_tick_queue(queue_name: &str) -> bool {
    queue_name.ends_with(&format!("wkf_workflow_{LOCK_TICK_QUEUE_ID}"))
        && queue_name.starts_with("__")
}

/// The topic a queue's messages are sent to: its name with every character
/// outside `[A-Za-z0-9-_]` replaced by `-`.
pub fn topic(queue_name: &str) -> String {
    queue_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect()
}

/// What a message carries.
#[derive(Clone, Debug, PartialEq)]
pub enum Payload {
    /// A run's message: an orchestrator or a step (`WorkflowInvokePayload`).
    Invoke(Box<QueueMessage>),
    /// A lock tick.
    LockTick(LockTickMessage),
    /// A health check probe.
    HealthCheck(HealthCheck),
}

/// A health check probe (`HealthCheckPayload`): the delivery answers it on
/// the stream [`HealthCheck::stream_name`] of the run
/// [`HealthCheck::run_id`].
#[derive(Clone, Debug, PartialEq)]
pub struct HealthCheck {
    /// Names the probe.
    pub correlation_id: String,
    /// The run the prober is about to create, whose public key the answer
    /// carries.
    pub probe_run_id: Option<String>,
}

impl HealthCheck {
    /// The run the answer's stream belongs to.
    pub fn run_id(&self) -> String {
        format!("wrun_hc_{}", self.correlation_id)
    }

    /// The stream the answer is written to.
    pub fn stream_name(&self) -> String {
        format!("__health_check__{}", self.correlation_id)
    }
}

/// A message body: its payload, the queue it was sent to, and the
/// deployment it was addressed to when the sender named one.
#[derive(Clone, Debug, PartialEq)]
pub struct Envelope {
    /// The payload.
    pub payload: Payload,
    /// The queue the message was sent to.
    pub queue_name: String,
    /// The deployment the sender addressed it to.
    pub deployment_id: Option<String>,
}

impl Envelope {
    /// Encodes the envelope as the SDK's CBOR transport does.
    pub fn encode(&self) -> Vec<u8> {
        let payload = match &self.payload {
            Payload::Invoke(message) => invoke_value(message),
            Payload::LockTick(tick) => map(vec![
                ("__lockTick", Value::Bool(true)),
                ("id", Value::Text(tick.id.clone())),
                ("deploymentId", Value::Text(tick.deployment_id.clone())),
            ]),
            Payload::HealthCheck(check) => {
                let mut entries = vec![
                    ("__healthCheck", Value::Bool(true)),
                    ("correlationId", Value::Text(check.correlation_id.clone())),
                ];
                if let Some(run) = &check.probe_run_id {
                    entries.push(("probeRunId", Value::Text(run.clone())));
                }
                map(entries)
            }
        };
        let mut entries = vec![
            ("payload", payload),
            ("queueName", Value::Text(self.queue_name.clone())),
        ];
        if let Some(deployment) = &self.deployment_id {
            entries.push(("deploymentId", Value::Text(deployment.clone())));
        }
        let mut out = Vec::new();
        wire::encode(&map(entries), &mut out);
        out
    }

    /// Decodes a message body: CBOR, else JSON (the SDK's dual transport).
    pub fn decode(body: &[u8]) -> Result<Envelope, String> {
        let value = match wire::decode(body) {
            Ok(value) if value.is_map() => value,
            _ => serde_json::from_slice(body)
                .map(wire::from_json)
                .map_err(|error| format!("message body is neither CBOR nor JSON: {error}"))?,
        };
        let mut value = value;
        let queue_name = take_field(&mut value, "queueName")
            .and_then(|name| name.into_text().ok())
            .ok_or("message has no queueName")?;
        let deployment_id = take_field(&mut value, "deploymentId")
            .and_then(|deployment| deployment.into_text().ok())
            .filter(|deployment| !deployment.is_empty());
        let payload = normalize(take_field(&mut value, "payload").ok_or("message has no payload")?);
        let payload = if field(&payload, "__healthCheck") == Some(&Value::Bool(true)) {
            let text = |name| {
                field(&payload, name)
                    .and_then(Value::as_text)
                    .map(str::to_owned)
            };
            Payload::HealthCheck(HealthCheck {
                correlation_id: text("correlationId").ok_or("health check has no correlationId")?,
                probe_run_id: text("probeRunId").or_else(|| text("runId")),
            })
        } else if field(&payload, "__lockTick") == Some(&Value::Bool(true)) {
            let text = |name| {
                field(&payload, name)
                    .and_then(Value::as_text)
                    .map(str::to_owned)
                    .ok_or(format!("lock tick has no {name}"))
            };
            Payload::LockTick(LockTickMessage {
                id: text("id")?,
                deployment_id: text("deploymentId")?,
            })
        } else {
            let workflow = workflow_name(&queue_name)
                .ok_or_else(|| format!("{queue_name} is not a workflow's queue"))?;
            Payload::Invoke(Box::new(invoke_message(payload, workflow, &queue_name)?))
        };
        Ok(Envelope {
            payload,
            queue_name,
            deployment_id,
        })
    }
}

/// The run spec version a message carries: its `runInput`'s, else its
/// `runContext`'s, else its `runSpecVersion` (`messageRunSpecVersion`).
pub fn spec_version(message: &QueueMessage) -> Option<u32> {
    message
        .run_input
        .as_ref()
        .map(|input| input.spec_version)
        .or_else(|| message.run_context.as_ref().map(|c| c.spec_version))
        .or((message.run_spec_version > 0).then_some(message.run_spec_version))
}

/// Whether a message belongs to a run with one orchestrator at a time.
pub fn is_single_orchestrator(message: &QueueMessage) -> bool {
    spec_version(message).is_some_and(|spec| spec >= SPEC_VERSION_SINGLE_ORCHESTRATOR)
}

/// Whether a message wakes its run's orchestrator: not a step's, and not an
/// intermediate hop of a wait's timer.
pub fn is_orchestrator(message: &QueueMessage) -> bool {
    message.step_id.is_none()
        && !message
            .wait_continuation
            .as_ref()
            .is_some_and(|wait| wait.resume_at.is_some())
}

/// The concurrency key of a message on a queue (`concurrencyKeyOf`): the
/// run ID of a single-orchestrator run's orchestrator message, so Vercel
/// Queues runs one at a time and coalesces the others into it;
/// `lock-tick:<id>` for a lock tick; none for anything else.
pub fn concurrency_key(queue_name: &str, payload: &Payload) -> Option<String> {
    if !is_flow_queue(queue_name) {
        return None;
    }
    match payload {
        Payload::LockTick(tick) => Some(format!("lock-tick:{}", tick.id)),
        Payload::Invoke(message) if is_single_orchestrator(message) && is_orchestrator(message) => {
            Some(message.run_id.as_str().to_owned())
        }
        _ => None,
    }
}

/// The message that continues a single-orchestrator run's orchestrator
/// message on a new one (`singleOrchestratorContinuationPayload`): what it
/// is a wake for, without what marks a first or recovered delivery. `None`
/// for a message that is not one.
pub fn continuation(message: &QueueMessage) -> Option<QueueMessage> {
    if !is_single_orchestrator(message) || !is_orchestrator(message) {
        return None;
    }
    Some(QueueMessage {
        run_id: message.run_id.clone(),
        workflow_name: message.workflow_name.clone(),
        queue_name: message.queue_name.clone(),
        run_context: message.run_context.clone(),
        trace_carrier: message.trace_carrier.clone(),
        wait_continuation: message.wait_continuation.clone(),
        complete_waits: message.complete_waits.clone(),
        hook_input: message.hook_input.clone(),
        run_spec_version: spec_version(message).unwrap_or_default(),
        deployment_id: message.deployment_id.clone(),
        ..QueueMessage::default()
    })
}

/// The `Vqs-Delay-Seconds` and `Vqs-Retention-Seconds` of a send: the
/// retention clamped to what Vercel Queues accepts, and the delay to an hour
/// short of the retention (`max_delay` without one). Zero sends no header.
pub fn lifetime(delay: Millis, retention: Option<Millis>, max_delay: u64) -> (u64, Option<u64>) {
    let retention = retention.map(|retention| {
        retention
            .0
            .div_ceil(1000)
            .clamp(MIN_RETENTION_SECONDS, MAX_RETENTION_SECONDS)
    });
    let cap = match retention {
        Some(retention) => retention.saturating_sub(RETENTION_DELAY_BUFFER_SECONDS),
        None => max_delay,
    };
    (delay.0.div_ceil(1000).min(cap), retention)
}

/// The visibility timeout of a failed delivery's retry
/// (`getHandlerErrorRetryAfterSeconds`): one second doubling with each
/// delivery up to 15 minutes, less up to a quarter of it at random
/// (`random` in `[0, 1)`), and never shorter than the failure's own
/// `retry_after`.
pub fn retry_seconds(delivery_count: u32, retry_after: Option<Millis>, random: f64) -> u64 {
    let backoff = 2f64
        .powi(delivery_count.saturating_sub(1).min(30) as i32)
        .clamp(1.0, MAX_VISIBILITY_SECONDS as f64) as u64;
    let jitter = (random * ((backoff as f64 * 0.25).ceil() + 1.0)).floor() as u64;
    let jittered = backoff.saturating_sub(jitter).max(1);
    let asked = retry_after
        .filter(|after| after.0 > 0)
        .map(|after| after.0.div_ceil(1000).min(MAX_VISIBILITY_SECONDS))
        .unwrap_or(1);
    jittered.max(asked)
}

/// Why a single-orchestrator message asked to hand off continues on a new
/// message instead (`orchestratorMessageRotation`): it expires within four
/// hours, or it is within 100 handoffs of the 10,000 Vercel Queues makes.
pub fn rotation(delivery: &Delivery, now: Timestamp) -> Option<&'static str> {
    let expires = delivery.expires_at.or_else(|| {
        delivery
            .created_at
            .map(|created| Timestamp(created.0 + DEFAULT_RETENTION_SECONDS as i64 * 1000))
    });
    if expires.is_some_and(|expires| now.0 >= expires.0 - ROTATION_EXPIRY_MARGIN_SECONDS * 1000) {
        return Some("expiry");
    }
    (delivery.handoff_count >= MAX_HANDOFFS - ROTATION_HANDOFF_MARGIN).then_some("handoff-bound")
}

/// Where requests to Vercel Queues go.
#[derive(Clone, Debug, PartialEq)]
pub enum Route {
    /// Each region's own host, `https://<region>.vercel-queue.com/api/v3`,
    /// as a deployment reaches it with its OIDC token.
    Direct,
    /// Vercel's API proxy at `<url>/queues-proxy/api/v3`, which forwards
    /// to the region in `x-vercel-queue-region`, as a client with a Vercel
    /// token reaches it.
    Proxy(String),
    /// One URL for every region.
    Url(String),
}

/// A client of Vercel Queues.
#[derive(Clone, Debug, PartialEq)]
pub struct Queue {
    /// Where requests go.
    pub route: Route,
    /// Headers every request carries: its authorization, user agent and,
    /// through the proxy, the project's headers.
    pub headers: Vec<(String, String)>,
    /// The deployment this process runs, which messages are addressed to
    /// when they name none.
    pub deployment_id: String,
    /// The region messages of runs whose IDs name none are sent to.
    pub region: String,
    /// The queue namespace (`WORKFLOW_QUEUE_NAMESPACE`), empty for none.
    pub namespace: String,
    /// The longest delay of a message without a retention.
    pub max_delay: u64,
}

/// A message ready to send.
#[derive(Clone, Debug, PartialEq)]
pub struct Outgoing {
    /// The region whose queue takes it.
    pub region: String,
    /// The topic it goes to.
    pub topic: String,
    /// The deployment it is addressed to.
    pub deployment_id: String,
    /// The headers that describe it.
    pub headers: Vec<(String, String)>,
    /// Its body: an encoded [`Envelope`].
    pub body: Vec<u8>,
}

impl Queue {
    /// Prepares a run's message: to its workflow's queue (or the queue it
    /// names), in its run's region, addressed to its deployment, with its
    /// keys and lifetime.
    pub fn message(&self, message: &QueueMessage, now: Timestamp) -> Outgoing {
        let queue_name = if message.queue_name.is_empty() {
            queue_name(&message.workflow_name, &self.namespace)
        } else {
            message.queue_name.clone()
        };
        let explicit = (!message.deployment_id.is_empty()).then(|| message.deployment_id.clone());
        let delay = message
            .not_before
            .map(|at| Millis((at.0 - now.0).max(0) as u64))
            .unwrap_or_default();
        let mut headers = vec![(
            "x-vercel-workflow-run-id".to_owned(),
            message.run_id.as_str().to_owned(),
        )];
        if let Some(step) = &message.step_id {
            headers.push(("x-vercel-workflow-step-id".into(), step.as_str().to_owned()));
        }
        let region = run_id::region_of(message.run_id.as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| self.region.clone());
        self.prepare(
            Envelope {
                payload: Payload::Invoke(Box::new(message.clone())),
                queue_name,
                deployment_id: explicit,
            },
            region,
            &message.idempotency_key,
            delay,
            message.retention,
            headers,
        )
    }

    /// Prepares a lock tick message, due at `not_before`.
    pub fn lock_tick(
        &self,
        tick: &LockTickMessage,
        not_before: Timestamp,
        idempotency_key: &str,
        now: Timestamp,
    ) -> Outgoing {
        self.prepare(
            Envelope {
                payload: Payload::LockTick(tick.clone()),
                queue_name: lock_tick_queue_name(&self.namespace),
                deployment_id: Some(tick.deployment_id.clone()),
            },
            self.region.clone(),
            idempotency_key,
            Millis((not_before.0 - now.0).max(0) as u64),
            None,
            Vec::new(),
        )
    }

    fn prepare(
        &self,
        envelope: Envelope,
        region: String,
        idempotency_key: &str,
        delay: Millis,
        retention: Option<Millis>,
        mut headers: Vec<(String, String)>,
    ) -> Outgoing {
        if !idempotency_key.is_empty() {
            headers.push(("Vqs-Idempotency-Key".into(), idempotency_key.to_owned()));
        }
        if let Some(key) = concurrency_key(&envelope.queue_name, &envelope.payload) {
            headers.push(("Vqs-Experimental-Concurrency-Key".into(), key));
        }
        let (delay, retention) = lifetime(delay, retention, self.max_delay);
        if delay > 0 {
            headers.push(("Vqs-Delay-Seconds".into(), delay.to_string()));
        }
        if let Some(retention) = retention {
            headers.push(("Vqs-Retention-Seconds".into(), retention.to_string()));
        }
        Outgoing {
            region,
            topic: topic(&envelope.queue_name),
            deployment_id: envelope
                .deployment_id
                .clone()
                .unwrap_or_else(|| self.deployment_id.clone()),
            headers,
            body: envelope.encode(),
        }
    }

    /// The request that sends one message: `POST /topic/{topic}`.
    pub fn send_request(&self, message: &Outgoing, now: Timestamp) -> Request {
        let mut headers = message.headers.clone();
        headers.push(("Content-Type".into(), CONTENT_TYPE.into()));
        self.request(
            Method::Post,
            &message.region,
            &format!("/topic/{}", component(&message.topic)),
            &message.deployment_id,
            headers,
            message.body.clone(),
            now,
        )
    }

    /// The request that sends messages of one region, deployment and topic
    /// at once, at most [`MAX_BATCH`]: `POST /topic/{topic}/batch`, a
    /// `multipart/mixed` body with a part per message.
    pub fn batch_request(&self, messages: &[Outgoing], boundary: &str, now: Timestamp) -> Request {
        let mut body = Vec::new();
        for message in messages {
            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            let mut headers = message.headers.clone();
            headers.push(("Content-Type".into(), CONTENT_TYPE.into()));
            for (name, value) in headers {
                body.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
            }
            body.extend_from_slice(b"\r\n");
            body.extend_from_slice(&message.body);
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        let first = &messages[0];
        self.request(
            Method::Post,
            &first.region,
            &format!("/topic/{}/batch", component(&first.topic)),
            &first.deployment_id,
            vec![(
                "Content-Type".into(),
                format!("multipart/mixed; boundary={boundary}"),
            )],
            body,
            now,
        )
    }

    /// The request that claims a pushed message by its ID, for a delivery
    /// whose push carried no receipt handle.
    pub fn receive_request(&self, delivery: &Delivery, now: Timestamp) -> Request {
        self.request(
            Method::Post,
            &delivery.region,
            &format!(
                "{}/id/{}",
                consumer_path(delivery),
                component(&delivery.message_id)
            ),
            &self.deployment_id,
            vec![
                ("Accept".into(), "multipart/mixed".into()),
                (
                    "Vqs-Visibility-Timeout-Seconds".into(),
                    LEASE_SECONDS.to_string(),
                ),
            ],
            Vec::new(),
            now,
        )
    }

    /// The request that acknowledges a delivery. `coalesced` is how many
    /// messages coalesced into it the last run covers, zero for none.
    pub fn ack_request(&self, delivery: &Delivery, coalesced: u32, now: Timestamp) -> Request {
        let mut headers = Vec::new();
        if coalesced > 0 {
            headers.push((
                "Vqs-Experimental-If-Coalesced".into(),
                coalesced.to_string(),
            ));
        }
        self.request(
            Method::Delete,
            &delivery.region,
            &lease_path(delivery),
            &self.deployment_id,
            headers,
            Vec::new(),
            now,
        )
    }

    /// The request that hides a delivery's message for `seconds`, renewing
    /// its lease or delaying its next delivery; with `handoff`, it releases
    /// the message for its next delivery at once, which is not an attempt.
    pub fn visibility_request(
        &self,
        delivery: &Delivery,
        seconds: u64,
        handoff: bool,
        now: Timestamp,
    ) -> Request {
        let mut headers = vec![("Content-Type".into(), "application/json".into())];
        if handoff {
            headers.push(("Vqs-Experimental-Handoff".into(), "1".into()));
        }
        let seconds = if handoff {
            0
        } else {
            seconds.min(MAX_VISIBILITY_SECONDS)
        };
        self.request(
            Method::Patch,
            &delivery.region,
            &lease_path(delivery),
            &self.deployment_id,
            headers,
            format!("{{\"visibilityTimeoutSeconds\":{seconds}}}").into_bytes(),
            now,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn request(
        &self,
        method: Method,
        region: &str,
        path: &str,
        deployment_id: &str,
        extra: Vec<(String, String)>,
        body: Vec<u8>,
        now: Timestamp,
    ) -> Request {
        let mut headers = self.headers.clone();
        let base = match &self.route {
            Route::Direct => format!("https://{region}.vercel-queue.com/api/v3"),
            Route::Proxy(url) => {
                headers.push(("x-vercel-queue-region".into(), region.to_owned()));
                format!("{}/queues-proxy/api/v3", url.trim_end_matches('/'))
            }
            Route::Url(url) => url.trim_end_matches('/').to_owned(),
        };
        headers.extend(extra);
        headers.push(("Vqs-Client-Ts".into(), format_iso(now.0)));
        if !deployment_id.is_empty() {
            headers.push(("Vqs-Deployment-Id".into(), deployment_id.to_owned()));
        }
        Request {
            method,
            url: format!("{base}{path}"),
            headers,
            body,
        }
    }
}

/// A send Vercel Queues refused, or one that got no answer.
#[derive(Clone, Debug, PartialEq)]
pub struct SendFailure {
    /// The status, `None` when the send got no answer.
    pub status: Option<u16>,
    /// The `Vqs-Error-Code` header.
    pub code: String,
    /// The wait `Retry-After` asks for.
    pub retry_after: Option<Millis>,
    /// What went wrong.
    pub message: String,
}

impl SendFailure {
    /// A send that got no answer.
    pub fn transport(message: impl Into<String>) -> Self {
        SendFailure {
            status: None,
            code: String::new(),
            retry_after: None,
            message: message.into(),
        }
    }

    /// How long to wait before sending again after the `retry`-th failure
    /// (0-based), plus `jitter`, or `None` when sending again is no use: a
    /// failure with no answer, a 5xx (but a 503 of an unconfigured consumer
    /// registry) and a 429 asking for at most 5 seconds are sent again, the
    /// SDK's send retries.
    pub fn retry_delay(&self, retry: u32, jitter: Millis) -> Option<Millis> {
        let backoff = Millis(if retry == 0 { 100 } else { 500 } + jitter.0);
        match self.status {
            None => Some(backoff),
            Some(429) => match self.retry_after {
                Some(after) if after.0 > 5_000 => None,
                Some(after) => Some(Millis(backoff.0.max(after.0))),
                None => Some(backoff),
            },
            Some(503) if self.code == "consumer_registry_not_configured" => None,
            Some(status) if status >= 500 => Some(backoff),
            _ => None,
        }
    }

    /// The World error of the failure: `deployment_unavailable` when Vercel
    /// Queues found no consumer of the deployment the message is addressed
    /// to.
    pub fn error(&self, deployment_id: &str) -> WorldError {
        if self.status == Some(502) && self.code == "consumer_discovery_failed" {
            return errors::world_error(
                "deployment_unavailable",
                format!("deployment {deployment_id:?} is not available to receive the message"),
            );
        }
        let status = match self.status {
            Some(status) => format!("{status}: "),
            None => String::new(),
        };
        errors::world_error(
            "QUEUE_SEND_FAILED",
            format!("queue send failed: {status}{}", self.message),
        )
    }
}

/// The most attempts of one send, the first included.
pub const SEND_MAX_ATTEMPTS: u32 = 3;

/// How long after the first attempt of a send a retry may start.
pub const SEND_RETRY_BUDGET: Millis = Millis(35_000);

/// Reads the answer to a send: the message's ID, empty when Vercel Queues
/// failed over to another region that cannot name it (202).
pub fn read_send(response: &Response, now: Timestamp) -> Result<String, SendFailure> {
    refused(response, now)?;
    if response.status == 202 {
        return Ok(String::new());
    }
    let body: serde_json::Value = serde_json::from_slice(&response.body)
        .map_err(|error| SendFailure::transport(format!("invalid send answer: {error}")))?;
    Ok(body
        .get("messageId")
        .and_then(|id| id.as_str())
        .unwrap_or_default()
        .to_owned())
}

/// Reads the answer to a batch of `count` messages: each message's ID, or
/// its own refusal.
pub fn read_batch(
    response: &Response,
    count: usize,
    deployment_id: &str,
    now: Timestamp,
) -> Result<Vec<Result<QueueResult, WorldError>>, SendFailure> {
    refused(response, now)?;
    let body: serde_json::Value = serde_json::from_slice(&response.body)
        .map_err(|error| SendFailure::transport(format!("invalid batch answer: {error}")))?;
    let results = body
        .get("results")
        .and_then(|results| results.as_array())
        .filter(|results| results.len() == count)
        .ok_or_else(|| SendFailure {
            status: Some(500),
            code: String::new(),
            retry_after: None,
            message: format!("batch answer does not cover its {count} messages"),
        })?;
    Ok(results
        .iter()
        .map(|result| {
            if result.get("status").and_then(|s| s.as_str()) == Some("failed") {
                let status = result
                    .get("statusCode")
                    .and_then(|s| s.as_u64())
                    .unwrap_or(500) as u16;
                let failure = SendFailure {
                    status: Some(status),
                    code: String::new(),
                    retry_after: None,
                    message: result
                        .get("error")
                        .and_then(|e| e.as_str())
                        .unwrap_or_default()
                        .to_owned(),
                };
                return Err(failure.error(deployment_id));
            }
            Ok(QueueResult {
                message_id: result
                    .get("messageId")
                    .and_then(|id| id.as_str())
                    .unwrap_or_default()
                    .to_owned(),
            })
        })
        .collect())
}

/// One delivery of a message: where its lease lives, its counts and, once
/// claimed, its body.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Delivery {
    /// The topic it came from.
    pub topic: String,
    /// The consumer group it was delivered to.
    pub consumer_group: String,
    /// The message's ID, the same on every delivery of it.
    pub message_id: String,
    /// The lease's handle; empty until the message is claimed.
    pub receipt_handle: String,
    /// The message's deliveries, handoffs included; zero when unknown.
    pub delivery_count: u32,
    /// The message's handoffs.
    pub handoff_count: u32,
    /// When the lease expires, when known.
    pub visibility_deadline: Option<Timestamp>,
    /// When the message was first sent, when known.
    pub created_at: Option<Timestamp>,
    /// When Vercel Queues drops the message, when known.
    pub expires_at: Option<Timestamp>,
    /// The region of the queue that delivered it, which its lease lives in.
    pub region: String,
    /// The message's body.
    pub body: Vec<u8>,
}

impl Delivery {
    /// The delivery's attempt: its deliveries less its handoffs, which are
    /// not attempts.
    pub fn attempt(&self) -> u32 {
        self.delivery_count
            .saturating_sub(self.handoff_count)
            .max(1)
    }

    /// Whether the message must be claimed with [`Queue::receive_request`]
    /// before it runs.
    pub fn needs_receive(&self) -> bool {
        self.receipt_handle.is_empty()
    }
}

/// Reads a pushed delivery: in binary mode (`ce-type:
/// com.vercel.queue.v2beta`) its lease and body are in the request; a
/// structured CloudEvent names the message to claim by ID. `region` is the
/// region of the lease when the push names none.
pub fn read_push(
    headers: &[(String, String)],
    body: &[u8],
    region: &str,
) -> Result<Delivery, String> {
    if body.len() > MAX_PAYLOAD_BYTES {
        return Err("queue delivery is too large".into());
    }
    let header = |name| find(headers, name).unwrap_or_default().trim().to_owned();
    let mut delivery = if header("ce-type") == "com.vercel.queue.v2beta" {
        let receipt_handle = header("ce-vqsreceipthandle");
        Delivery {
            topic: header("ce-vqsqueuename"),
            consumer_group: header("ce-vqsconsumergroup"),
            message_id: header("ce-vqsmessageid"),
            delivery_count: header("ce-vqsdeliverycount").parse().unwrap_or(0),
            handoff_count: header("ce-vqsexperimentalhandoffcount")
                .parse()
                .unwrap_or(0),
            visibility_deadline: time(&header("ce-vqsvisibilitydeadline")),
            created_at: time(&header("ce-vqscreatedat")),
            expires_at: time(&header("ce-vqsexpiresat")),
            body: if receipt_handle.is_empty() {
                Vec::new()
            } else {
                body.to_vec()
            },
            receipt_handle,
            region: String::new(),
        }
    } else {
        if !header("content-type").contains("application/cloudevents+json") {
            return Err("invalid queue delivery".into());
        }
        let event: serde_json::Value =
            serde_json::from_slice(body).map_err(|_| "invalid queue delivery")?;
        let data = |name: &str| event["data"][name].as_str().unwrap_or_default().to_owned();
        Delivery {
            topic: data("queueName"),
            consumer_group: data("consumerGroup"),
            message_id: data("messageId"),
            ..Delivery::default()
        }
    };
    if delivery.topic.is_empty()
        || delivery.consumer_group.is_empty()
        || delivery.message_id.is_empty()
    {
        return Err("invalid queue delivery".into());
    }
    let pushed = header("ce-vqsregion");
    delivery.region = if run_id::region_id(&pushed).is_some() {
        pushed
    } else {
        region.to_owned()
    };
    Ok(delivery)
}

/// Reads the answer to a [`Queue::receive_request`]: the delivery with its
/// lease and body, or `None` when the message is no longer there to claim.
pub fn read_received(
    mut delivery: Delivery,
    response: &Response,
    now: Timestamp,
) -> Result<Option<Delivery>, String> {
    match response.status {
        200 => {}
        404 | 409 | 410 => return Ok(None),
        status => return Err(format!("receive queue message: HTTP {status}")),
    }
    let content_type = response.header("content-type").unwrap_or_default();
    let boundary = content_type
        .split(';')
        .filter_map(|param| param.trim().strip_prefix("boundary="))
        .next()
        .map(|b| b.trim_matches('"').to_owned())
        .ok_or_else(|| {
            format!("receive queue message: answer is {content_type:?}, not multipart")
        })?;
    let Some((headers, body)) = first_part(&response.body, &boundary) else {
        return Ok(None);
    };
    let header = |name| find(&headers, name).unwrap_or_default().to_owned();
    delivery.receipt_handle = header("vqs-receipt-handle");
    if delivery.receipt_handle.is_empty() || header("vqs-message-id").is_empty() {
        return Err("invalid queue message".into());
    }
    delivery.created_at = time(&header("vqs-timestamp"));
    delivery.delivery_count = header("vqs-delivery-count").parse().unwrap_or(0);
    delivery.handoff_count = header("vqs-experimental-handoff-count")
        .parse()
        .unwrap_or(0);
    delivery.expires_at = time(&header("vqs-expires-at"));
    delivery.visibility_deadline = Some(Timestamp(now.0 + LEASE_SECONDS as i64 * 1000));
    delivery.body = body;
    Ok(Some(delivery))
}

/// The answer to an acknowledgment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ack {
    /// The message is gone.
    Done,
    /// Vercel Queues refused: this many messages were coalesced into the
    /// delivery, more than its last run covered.
    Coalesced(u32),
}

/// Reads the answer to a [`Queue::ack_request`]. A message already gone
/// counts as acknowledged.
pub fn read_ack(response: &Response) -> Result<Ack, String> {
    if (200..300).contains(&response.status) || response.status == 404 {
        return Ok(Ack::Done);
    }
    if response.status == 409
        && response.header("vqs-error-code") == Some("concurrency_coalesced_pending")
    {
        let count = response
            .header("vqs-experimental-coalesced")
            .and_then(|count| count.trim().parse::<u32>().ok())
            .filter(|count| *count > 0)
            .or_else(|| {
                let body: serde_json::Value = serde_json::from_slice(&response.body).ok()?;
                body.get("coalescedCount")?.as_u64().map(|n| n as u32)
            })
            .filter(|count| *count > 0);
        if let Some(count) = count {
            return Ok(Ack::Coalesced(count));
        }
    }
    Err(format!(
        "acknowledge queue message: HTTP {}: {}",
        response.status,
        String::from_utf8_lossy(&response.body)
    ))
}

/// Reads the answer to a [`Queue::visibility_request`]: the outcome of a
/// handoff Vercel Queues reports, such as `accepted`.
pub fn read_visibility(response: &Response) -> Result<Option<String>, String> {
    if !(200..300).contains(&response.status) {
        return Err(format!(
            "change queue message visibility: HTTP {}: {}",
            response.status,
            String::from_utf8_lossy(&response.body)
        ));
    }
    Ok(response
        .header("vqs-experimental-handoff")
        .map(str::to_owned))
}

/// The payload of a run's message (`WorkflowInvokePayload`).
fn invoke_value(message: &QueueMessage) -> Value {
    let mut value = Value::serialized(message).unwrap_or(Value::Map(Vec::new()));
    for name in [
        "workflowName",
        "queueName",
        "notBefore",
        "idempotencyKey",
        "deploymentId",
        "retention",
        "delivery",
        "replayDivergenceCount",
    ] {
        take_field(&mut value, name);
    }
    if message.replay_divergence_count > 0 {
        set_field(
            &mut value,
            "replayDivergence",
            map(vec![
                ("eventId", Value::Text(String::new())),
                (
                    "count",
                    Value::Integer(message.replay_divergence_count.into()),
                ),
            ]),
        );
    }
    if let Some(Value::Map(entries)) = field(&value, "waitContinuation").cloned() {
        let renamed = entries
            .into_iter()
            .map(|(key, item)| match key.as_text() {
                Some("resumeAt") => (Value::Text("resumeAtMs".into()), item),
                Some("hopAt") => (Value::Text("hopAtMs".into()), item),
                _ => (key, item),
            })
            .collect();
        set_field(&mut value, "waitContinuation", Value::Map(renamed));
    }
    if let Some(hook) = value
        .as_map_mut()
        .and_then(|entries| {
            entries
                .iter_mut()
                .find(|(key, _)| key.as_text() == Some("runInput"))
        })
        .and_then(|(_, input)| input.as_map_mut())
        .and_then(|entries| {
            entries
                .iter_mut()
                .find(|(key, _)| key.as_text() == Some("startHook"))
        })
        .map(|(_, hook)| hook)
    {
        if let Some(until) = field(hook, "tokenRetentionUntil")
            .and_then(Value::as_integer)
            .and_then(|until| i64::try_from(until).ok())
        {
            set_field(hook, "tokenRetentionUntil", wire::date(until));
        }
    }
    tag_bytes(&mut value);
    value
}

/// Reads a run's message of a workflow's queue.
fn invoke_message(mut payload: Value, workflow: &str, queue: &str) -> Result<QueueMessage, String> {
    let run_id = field(&payload, "runId")
        .and_then(Value::as_text)
        .map(str::to_owned)
        .ok_or("message has no runId")?;
    if let Some(divergence) = take_field(&mut payload, "replayDivergence") {
        if let Some(count) = uint(field(&divergence, "count")) {
            set_field(
                &mut payload,
                "replayDivergenceCount",
                Value::Integer(count.into()),
            );
        }
    }
    if let Some(Value::Map(entries)) = take_field(&mut payload, "waitContinuation") {
        let renamed = entries
            .into_iter()
            .map(|(key, item)| match key.as_text() {
                Some("resumeAtMs") => (Value::Text("resumeAt".into()), item),
                Some("hopAtMs") => (Value::Text("hopAt".into()), item),
                _ => (key, item),
            })
            .collect();
        set_field(&mut payload, "waitContinuation", Value::Map(renamed));
    }
    if let Some(mut context) = take_field(&mut payload, "runContext") {
        if field(&context, "rootRunId").is_none() {
            set_field(&mut context, "rootRunId", Value::Text(run_id.clone()));
        }
        set_field(&mut payload, "runContext", context);
    }
    if field(&payload, "recovery") != Some(&Value::Bool(true)) {
        take_field(&mut payload, "recovery");
    }
    for name in [
        "requestedAt",
        "hookResumeTiming",
        "wakeEventId",
        "input",
        "invoke",
        "requestId",
    ] {
        take_field(&mut payload, name);
    }
    set_field(
        &mut payload,
        "workflowName",
        Value::Text(workflow.to_owned()),
    );
    set_field(&mut payload, "queueName", Value::Text(queue.to_owned()));
    let mut message: QueueMessage = payload
        .deserialized()
        .map_err(|error| format!("invalid workflow message: {error}"))?;
    message.run_id = RunId(run_id);
    Ok(message)
}

/// Tags byte strings as `cbor-x` writes a `Uint8Array`: tag 64.
fn tag_bytes(value: &mut Value) {
    match value {
        Value::Bytes(bytes) => {
            *value = Value::Tag(64, Box::new(Value::Bytes(std::mem::take(bytes))));
        }
        Value::Array(items) => items.iter_mut().for_each(tag_bytes),
        Value::Map(entries) => entries.iter_mut().for_each(|(_, item)| tag_bytes(item)),
        _ => {}
    }
}

fn prefix(namespace: &str) -> String {
    if namespace.is_empty() {
        "__wkf_workflow_".into()
    } else {
        format!("__{namespace}_wkf_workflow_")
    }
}

fn consumer_path(delivery: &Delivery) -> String {
    format!(
        "/topic/{}/consumer/{}",
        component(&delivery.topic),
        component(&delivery.consumer_group)
    )
}

fn lease_path(delivery: &Delivery) -> String {
    format!(
        "{}/lease/{}",
        consumer_path(delivery),
        component(&delivery.receipt_handle)
    )
}

/// Maps a refused send to its failure.
fn refused(response: &Response, now: Timestamp) -> Result<(), SendFailure> {
    if (200..300).contains(&response.status) {
        return Ok(());
    }
    let retry_after = response.header("retry-after").and_then(|value| {
        let value = value.trim();
        match value.parse::<f64>() {
            Ok(seconds) => Some(Millis((seconds.max(0.0) * 1000.0) as u64)),
            Err(_) => parse_http_date(value).map(|at| Millis((at - now.0).max(0) as u64)),
        }
    });
    Err(SendFailure {
        status: Some(response.status),
        code: response
            .header("vqs-error-code")
            .unwrap_or_default()
            .to_owned(),
        retry_after,
        message: String::from_utf8_lossy(&response.body).trim().to_owned(),
    })
}

fn time(text: &str) -> Option<Timestamp> {
    parse_iso(text).map(Timestamp)
}

fn map(entries: Vec<(&str, Value)>) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(key, item)| (Value::Text(key.to_owned()), item))
            .collect(),
    )
}

/// The headers and body of a multipart body's first part.
fn first_part(body: &[u8], boundary: &str) -> Option<(Headers, Vec<u8>)> {
    let delimiter = format!("--{boundary}");
    let start = position(body, delimiter.as_bytes())? + delimiter.len();
    let rest = &body[start..];
    if rest.starts_with(b"--") {
        return None;
    }
    let rest = rest.strip_prefix(b"\r\n").unwrap_or(rest);
    let split = position(rest, b"\r\n\r\n")?;
    let headers = std::str::from_utf8(&rest[..split])
        .ok()?
        .split("\r\n")
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            Some((name.trim().to_owned(), value.trim().to_owned()))
        })
        .collect();
    let content = &rest[split + 4..];
    let end = position(content, format!("\r\n{delimiter}").as_bytes()).unwrap_or(content.len());
    Some((headers, content[..end].to_vec()))
}

fn position(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

type Headers = Vec<(String, String)>;
