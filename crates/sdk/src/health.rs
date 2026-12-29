//! Health checks, as the Workflow SDK's `workflow/runtime` makes them: a
//! probe through a World's queue, which a deployment's flow route answers on
//! a stream, and the flow route's own answer to a `__health` request. The
//! core makes the probe and reads its answer; this module sends it and
//! polls.

use std::time::Duration;

use workflow_sdk_rs_core::health;
use workflow_sdk_rs_core::protocol::client::StreamsGetChunksInput;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::time::Millis;

use crate::worlds::World;

pub use workflow_sdk_rs_core::protocol::pure::{HealthCheckFormat, HealthCheckResult};

/// The options of [`health_check`], the Workflow SDK's
/// `HealthCheckOptions`.
#[derive(Clone, Debug, Default)]
pub struct HealthCheckOptions {
    /// How long to wait for the answer; 30 seconds when unset.
    pub timeout: Option<Duration>,
    /// The deployment to check; the World's own when unset.
    pub deployment_id: Option<String>,
    /// The run the caller is about to create: the answering deployment
    /// returns its public key as
    /// [`encryption_public_key`](HealthCheckResult::encryption_public_key).
    pub run_id: Option<String>,
    /// The queue namespace of the deployment to check; the one
    /// `WORKFLOW_QUEUE_NAMESPACE` names when unset. A caller outside the
    /// deployment's environment names it, since a probe on another
    /// namespace's queue is never answered.
    pub namespace: Option<String>,
}

/// Checks that a deployment executes deliveries, as the Workflow SDK's
/// `healthCheck` does: it queues a probe on `world`'s queue, which the
/// deployment's flow route answers on a stream of `world`, and reads the
/// stream until the answer arrives or the timeout passes. Being sent
/// through the queue, the probe passes the deployment's protection. The
/// result is unhealthy, with its error, when the probe could not be queued
/// or no answer arrived in time; otherwise it reports the deployment's
/// answer and how long it took.
pub async fn health_check<W: World + ?Sized>(
    world: &W,
    options: HealthCheckOptions,
) -> HealthCheckResult {
    let timeout = options
        .timeout
        .unwrap_or(Duration::from_millis(health::DEFAULT_HEALTH_CHECK_TIMEOUT));
    let failed = |error: String| HealthCheckResult {
        healthy: false,
        error: Some(error),
        ..HealthCheckResult::default()
    };
    // A World that tags run IDs with a region names the probe with one, so
    // the reader and the answering deployment reach the same region.
    let correlation_id = if world.features().regional_run_ids {
        match world.create_run_id("").await {
            Ok(id) => id,
            Err(error) => return failed(crate::client::world_failure(error).to_string()),
        }
    } else {
        crate::client::ulid()
    };
    let namespace = crate::client::queue_namespace(options.namespace.as_deref());
    let probe = match health::health_check(
        &correlation_id,
        options.run_id.as_deref(),
        (!namespace.is_empty()).then_some(namespace.as_str()),
        options.deployment_id.as_deref().unwrap_or_default(),
    ) {
        Ok(probe) => probe,
        Err(error) => return failed(error),
    };
    let start = tokio::time::Instant::now();
    if let Err(error) = world.queue(probe.queue).await {
        return failed(crate::client::world_failure(error).to_string());
    }
    let deadline = start + timeout;
    while tokio::time::Instant::now() < deadline {
        let read = read_answer(world, &probe.run_id.0, &probe.stream_name);
        if let Ok(Some(chunks)) = tokio::time::timeout_at(deadline, read).await
            && let Some(result) = health::parse_health_check_response(&chunks)
        {
            return HealthCheckResult {
                latency_ms: Some(start.elapsed().as_millis() as u64),
                ..result
            };
        }
        tokio::time::sleep(Duration::from_millis(health::HEALTH_CHECK_POLL_INTERVAL)).await;
    }
    failed(format!(
        "Health check timed out after {}ms",
        timeout.as_millis()
    ))
}

/// Reads the answer's stream to its end, or `None` when a read fails or
/// waits longer than the read timeout for the stream's next chunk or end.
async fn read_answer<W: World + ?Sized>(
    world: &W,
    run_id: &str,
    name: &str,
) -> Option<Vec<Payload>> {
    let read_timeout = Duration::from_millis(health::HEALTH_CHECK_READ_TIMEOUT);
    let mut chunks = Vec::new();
    let mut cursor = None;
    let mut next = 0;
    loop {
        // A page without a cursor ends at the chunks stored so far, so the
        // next read starts after the last chunk read.
        let page = world.streams().get_chunks(StreamsGetChunksInput {
            run_id: run_id.into(),
            name: name.to_owned(),
            start_index: (cursor.is_none() && next > 0).then_some(next),
            cursor: cursor.take(),
            wait: Some(Millis(health::HEALTH_CHECK_READ_TIMEOUT)),
            ..StreamsGetChunksInput::default()
        });
        let page = tokio::time::timeout(read_timeout, page).await.ok()?.ok()?;
        let read = !page.data.is_empty();
        if let Some(last) = page.data.last() {
            next = last.index as i64 + 1;
        }
        chunks.extend(page.data.into_iter().map(|chunk| chunk.data));
        if page.done && !page.has_more {
            return Some(chunks);
        }
        if !read && !page.has_more {
            return None;
        }
        cursor = page.cursor;
    }
}

/// The flow route's answer to `request` when it is a health check, as the
/// Workflow SDK's `withHealthCheck` answers, with `spec_version`, the
/// version the World declares; `None` for a request the route handles.
#[cfg(feature = "handlers")]
#[cfg_attr(
    not(any(
        feature = "vercel",
        feature = "remote",
        feature = "local",
        feature = "postgres"
    )),
    allow(dead_code)
)]
pub(crate) fn answer(
    request: &http::Request<bytes::Bytes>,
    spec_version: u32,
) -> Option<http::Response<bytes::Bytes>> {
    let url = request
        .uri()
        .path_and_query()
        .map_or("/", |target| target.as_str());
    let answer = health::with_health_check(request.method().as_str(), url, Some(spec_version), "")?;
    let mut response = http::Response::builder().status(answer.status as u16);
    for header in &answer.headers {
        response = response.header(&header.name, &header.value);
    }
    Some(
        response
            .body(bytes::Bytes::from(answer.body))
            .expect("a health check's answer is a valid response"),
    )
}

#[cfg(all(test, feature = "handlers"))]
mod tests {
    use super::*;

    #[test]
    fn answers_health_requests_with_the_worlds_spec_version() {
        let request = |method: &str, uri: &str| {
            http::Request::builder()
                .method(method)
                .uri(uri)
                .body(bytes::Bytes::new())
                .unwrap()
        };
        let response = answer(
            &request("POST", "/.well-known/workflow/v1/flow?__health"),
            11,
        )
        .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["content-type"], "application/json");
        assert_eq!(response.headers()["access-control-allow-origin"], "*");
        let body: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
        assert_eq!(body["endpoint"], "/.well-known/workflow/v1/flow");
        assert_eq!(body["specVersion"], 11);
        assert!(body.get("nodeVersion").is_none());
        let preflight = answer(&request("OPTIONS", "/flow?__health"), 11).unwrap();
        assert_eq!(preflight.status(), 204);
        assert!(answer(&request("POST", "/flow"), 11).is_none());
    }
}
