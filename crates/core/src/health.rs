//! Health checks, as the Workflow SDK makes and answers them outside a
//! delivery: the flow route's answer to a `__health` request
//! (`withHealthCheck`), the probe `healthCheck` sends through a World's
//! queue, and the reading of the probe's answer
//! (`parseHealthCheckResponse`). The answer a delivery writes for a probe
//! is [`aside::health_answer`](crate::aside::health_answer).

use serde_json::Value;

use crate::protocol::ids::RunId;
use crate::protocol::payload::Payload;
use crate::protocol::pure::{HealthCheckFormat, HealthCheckResult, HttpHeader, HttpResponse};
use crate::protocol::queue::{
    HealthCheckPayload, QueueInput, QueueOptions, QueuePayload, workflow_queue_prefix,
};
use crate::protocol::world::Capabilities;
use crate::protocol::{SPEC_VERSION_CURRENT, SPEC_VERSION_LEGACY, WORKFLOW_CORE_VERSION};

/// The query parameter that makes a request to the flow route a health
/// check.
pub const HEALTH_QUERY_PARAMETER: &str = "__health";

/// The queue a probe is sent on, under a namespace's queue prefix.
pub const HEALTH_CHECK_QUEUE_ID: &str = "health_check";

/// How long `healthCheck` waits for an answer by default, in milliseconds:
/// the Workflow SDK's `DEFAULT_HEALTH_CHECK_TIMEOUT`.
pub const DEFAULT_HEALTH_CHECK_TIMEOUT: u64 = 30_000;

/// How long `healthCheck` waits before reading the answer's stream again,
/// in milliseconds: the Workflow SDK's `HEALTH_CHECK_POLL_INTERVAL`.
pub const HEALTH_CHECK_POLL_INTERVAL: u64 = 100;

/// How long `healthCheck` waits for each read of the answer's stream, in
/// milliseconds, before it reads it again: the Workflow SDK's
/// `HEALTH_CHECK_READ_TIMEOUT`.
pub const HEALTH_CHECK_READ_TIMEOUT: u64 = 500;

/// The CORS headers of a health check's answer, which let another origin,
/// such as the observability UI, check the route: the Workflow SDK's
/// `HEALTH_CHECK_CORS_HEADERS`.
const HEALTH_CHECK_CORS_HEADERS: [(&str, &str); 3] = [
    ("Access-Control-Allow-Origin", "*"),
    ("Access-Control-Allow-Methods", "POST, OPTIONS, GET, HEAD"),
    ("Access-Control-Allow-Headers", "Content-Type"),
];

/// The answer of an app's flow route to a request of `method` to `url`, its
/// path and query, as the Workflow SDK's `withHealthCheck` answers: `None`
/// for a request that is not a health check, whose query has no `__health`
/// parameter, which the route handles. An `OPTIONS` preflight is answered
/// with 204 and the CORS headers; any other health check with 200, the
/// CORS headers after `Content-Type: application/json`, and the JSON
/// `{healthy, endpoint, specVersion, workflowCoreVersion, nodeVersion}`:
/// `endpoint` the request's path as its target carries it, `specVersion`
/// `spec_version` ([`SPEC_VERSION_CURRENT`] when none), and `nodeVersion`
/// only when `node_version` is not empty.
pub fn with_health_check(
    method: &str,
    url: &str,
    spec_version: Option<u32>,
    node_version: &str,
) -> Option<HttpResponse> {
    let url = url.split_once('#').map_or(url, |(url, _)| url);
    let (path, query) = url.split_once('?').unwrap_or((url, ""));
    if !has_query_parameter(query, HEALTH_QUERY_PARAMETER) {
        return None;
    }
    let cors = HEALTH_CHECK_CORS_HEADERS
        .iter()
        .map(|(name, value)| header(name, value));
    if method.eq_ignore_ascii_case("OPTIONS") {
        return Some(HttpResponse {
            status: 204,
            headers: cors.collect(),
            body: String::new(),
        });
    }
    let json = |value: &str| Value::from(value).to_string();
    let endpoint = if path.is_empty() { "/" } else { path };
    let mut body = format!(
        "{{\"healthy\":true,\"endpoint\":{},\"specVersion\":{},\"workflowCoreVersion\":{}",
        json(endpoint),
        spec_version.unwrap_or(SPEC_VERSION_CURRENT),
        json(WORKFLOW_CORE_VERSION),
    );
    if !node_version.is_empty() {
        body.push_str(&format!(",\"nodeVersion\":{}", json(node_version)));
    }
    body.push('}');
    Some(HttpResponse {
        status: 200,
        headers: std::iter::once(header("Content-Type", "application/json"))
            .chain(cors)
            .collect(),
        body,
    })
}

/// A health check's probe: what the Workflow SDK's `healthCheck` queues and
/// where it reads the answer.
#[derive(Clone, Debug, PartialEq)]
pub struct Probe {
    /// The message and the queue it is sent on.
    pub queue: QueueInput,
    /// The run the answer's stream belongs to.
    pub run_id: RunId,
    /// The answer's stream.
    pub stream_name: String,
}

/// The probe named `correlation_id`, as the Workflow SDK's `healthCheck`
/// makes it: the message `{__healthCheck, correlationId, probeRunId}` on
/// the `health_check` queue of `namespace`'s queue prefix, sent with
/// [`SPEC_VERSION_LEGACY`] so a deployment of any version reads it, to
/// `deployment_id` when not empty. The answer is read from the stream
/// [`HealthCheckPayload::stream_name`] of the run
/// [`HealthCheckPayload::stream_run_id`], which the answering delivery
/// writes. A namespace that is not lowercase letters and digits starting
/// with a letter is refused, as the SDK refuses it.
pub fn health_check(
    correlation_id: &str,
    probe_run_id: Option<&str>,
    namespace: Option<&str>,
    deployment_id: &str,
) -> Result<Probe, String> {
    if let Some(namespace) = namespace {
        let mut chars = namespace.chars();
        let valid = chars.next().is_some_and(|c| c.is_ascii_lowercase())
            && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
        if !valid {
            return Err(format!(
                "invalid queue namespace {namespace:?}: must be lowercase alphanumeric, starting with a letter"
            ));
        }
    }
    let payload = HealthCheckPayload {
        correlation_id: correlation_id.to_owned(),
        probe_run_id: probe_run_id.map(str::to_owned),
        ..HealthCheckPayload::default()
    };
    Ok(Probe {
        run_id: RunId::from(payload.stream_run_id()),
        stream_name: payload.stream_name(),
        queue: QueueInput {
            queue_name: format!(
                "{}{HEALTH_CHECK_QUEUE_ID}",
                workflow_queue_prefix(namespace.unwrap_or_default())
            ),
            message: QueuePayload::HealthCheck(payload),
            opts: QueueOptions {
                deployment_id: deployment_id.to_owned(),
                spec_version: Some(SPEC_VERSION_LEGACY),
                ..QueueOptions::default()
            },
        },
    })
}

/// What a health check's answer reports, read from its stream's chunks as
/// the Workflow SDK's `parseHealthCheckResponse` reads them: the chunks
/// joined and decoded as UTF-8, a JSON object with a boolean `healthy` read
/// with the fields it holds of the right type, and text that is not JSON,
/// the answer of a deployment before spec version 3, read as healthy in
/// the `text` format. `None` when there are no chunks, or they hold empty
/// text or JSON of another shape. The result has no latency or error.
pub fn parse_health_check_response(chunks: &[Payload]) -> Option<HealthCheckResult> {
    if chunks.is_empty() {
        return None;
    }
    let bytes: Vec<u8> = chunks
        .iter()
        .flat_map(|chunk| chunk.as_bytes())
        .copied()
        .collect();
    let text = String::from_utf8_lossy(&bytes);
    let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
    let response: Value = match serde_json::from_slice(text.as_bytes()) {
        Ok(response) => response,
        Err(_) if !text.is_empty() => {
            return Some(HealthCheckResult {
                healthy: true,
                format: Some(HealthCheckFormat::Text),
                ..HealthCheckResult::default()
            });
        }
        Err(_) => return None,
    };
    let response = response.as_object()?;
    let healthy = response.get("healthy")?.as_bool()?;
    let string = |name: &str| response.get(name)?.as_str().map(str::to_owned);
    let number = |name: &str| whole_u32(response.get(name)?);
    let capabilities = response
        .get("capabilities")
        .filter(|value| value.is_object())
        .and_then(|value| serde_json::from_value::<Capabilities>(value.clone()).ok());
    Some(HealthCheckResult {
        healthy,
        format: Some(HealthCheckFormat::Json),
        spec_version: number("specVersion"),
        workflow_core_version: string("workflowCoreVersion"),
        node_version: string("nodeVersion"),
        encryption_public_key: string("encryptionPublicKey"),
        hook_resume_input_version: number("hookResumeInputVersion"),
        child_run_completion_version: number("childRunCompletionVersion"),
        dynamic_workflow_version: number("dynamicWorkflowVersion"),
        capabilities,
        ..HealthCheckResult::default()
    })
}

/// A JSON number that is a whole number a `u32` holds.
fn whole_u32(value: &Value) -> Option<u32> {
    if let Some(n) = value.as_u64() {
        return u32::try_from(n).ok();
    }
    let n = value.as_f64()?;
    (n.fract() == 0.0 && (0.0..=f64::from(u32::MAX)).contains(&n)).then_some(n as u32)
}

/// Reports whether `query`, form-encoded, has a parameter named `name`, as
/// `URLSearchParams.has` reads it.
fn has_query_parameter(query: &str, name: &str) -> bool {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .any(|pair| form_decode(pair.split_once('=').map_or(pair, |(key, _)| key)) == name)
}

/// Decodes a form-encoded name: `+` is a space and `%XX` a byte.
fn form_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' => match (
                bytes.get(i + 1).and_then(hex),
                bytes.get(i + 2).and_then(hex),
            ) {
                (Some(high), Some(low)) => {
                    out.push(high << 4 | low);
                    i += 2;
                }
                _ => out.push(b'%'),
            },
            byte => out.push(byte),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex(byte: &u8) -> Option<u8> {
    (*byte as char).to_digit(16).map(|digit| digit as u8)
}

fn header(name: &str, value: &str) -> HttpHeader {
    HttpHeader {
        name: name.to_owned(),
        value: value.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_health_parameter_as_url_search_params_does() {
        assert!(has_query_parameter("__health", "__health"));
        assert!(has_query_parameter("a=1&__health=", "__health"));
        assert!(has_query_parameter("%5F%5Fhealth", "__health"));
        assert!(!has_query_parameter("__healthy", "__health"));
        assert!(!has_query_parameter("a=__health", "__health"));
    }
}
