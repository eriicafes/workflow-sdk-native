//! The Vercel World's errors as the protocol's: `errorForResponse` and
//! `errorFromV4Response` of `@workflow/world-vercel`, reported as
//! `@eriicafes/workflow-native`'s World adapter reports the SDK's error classes.

use ciborium::value::Value;
use workflow_sdk_rs_protocol::time::{Millis, Timestamp};
use workflow_sdk_rs_protocol::world::{LockHandoff, LockTickRef, WorldError, WorldErrorCode};

use super::backend::{FailureKind, Response};
use crate::wire::cbor_x::{decode, field, from_json, normalize, uint};
use crate::wire::{parse_http_date, parse_iso};

/// A failed response, before the operation that read it decides on it.
pub(crate) struct Refusal {
    /// The error the response maps to.
    pub(crate) error: WorldError,
    /// The response's status.
    pub(crate) status: u16,
    /// The body's `code`, else its `error`.
    pub(crate) code: Option<String>,
    /// `Retry-After` in seconds.
    pub(crate) retry_after: Option<f64>,
}

/// Maps a failed response. `operation` names it in the default message, as
/// the SDK does, such as `v4 createEvent failed: HTTP 500`.
pub(crate) fn refusal(response: &Response, operation: &str, now: Timestamp) -> Refusal {
    let status = response.status;
    let record = body(response);
    let text = |name: &str| {
        record
            .as_ref()
            .and_then(|record| field(record, name))
            .and_then(Value::as_text)
            .map(str::to_owned)
    };
    let mut message = format!("{operation} failed: HTTP {status}");
    if let Some(text) = text("message") {
        message = text;
    } else if record.is_none()
        && !response.body.is_empty()
        && let Ok(raw) = std::str::from_utf8(&response.body)
    {
        message = format!("{message} {raw}");
    }
    let code = text("code").or_else(|| text("error"));
    let retry_after = response
        .header("retry-after")
        .and_then(|value| parse_retry_after(value, now));
    let mitigated = response.header("x-vercel-mitigated");
    let mut error = classify(status, code.as_deref(), mitigated, message);
    error.status = Some(status);
    error.retry_after = retry_after
        .filter(|_| {
            matches!(status, 412 | 425 | 429) || error.name.as_deref() == Some("WorkflowWorldError")
        })
        .map(|seconds| Millis((seconds * 1000.0).ceil() as u64));
    if let Some(record) = &record {
        details(status, code.as_deref(), record, &mut error);
    }
    Refusal {
        error,
        status,
        code,
        retry_after,
    }
}

/// The error of a failed item of a batch: `{status, error, message}`.
pub(crate) fn item_error(status: u16, code: &str, message: &str) -> WorldError {
    let mut error = classify(status, Some(code), None, message.to_owned());
    error.status = Some(status);
    error
}

/// `WorkflowRunNotFoundError`.
pub(crate) fn run_not_found(run_id: &str) -> WorldError {
    error(
        WorldErrorCode::NotFound,
        "run_not_found",
        "WorkflowRunNotFoundError",
        format!("Workflow run \"{run_id}\" not found"),
    )
}

/// `HookNotFoundError`.
pub(crate) fn hook_not_found(token: &str) -> WorldError {
    error(
        WorldErrorCode::NotFound,
        "hook_not_found",
        "HookNotFoundError",
        format!("Hook not found: {token}"),
    )
}

/// A `WorkflowWorldError` with an SDK code, such as `SCHEMA_VALIDATION`.
pub(crate) fn world_error(code: &str, message: String) -> WorldError {
    error(
        WorldErrorCode::Internal,
        code,
        "WorkflowWorldError",
        message,
    )
}

/// A `WorkflowWorldError` the World refuses as invalid before sending.
pub(crate) fn invalid(message: String) -> WorldError {
    error(
        WorldErrorCode::InvalidArgument,
        "",
        "WorkflowWorldError",
        message,
    )
}

/// The `INVALID_ARGUMENT` `WorkflowWorldError` world-vercel's analytics
/// raise before sending: `{method}: {field} {detail}`.
pub(crate) fn invalid_argument(method: &str, field: &str, detail: &str) -> WorldError {
    error(
        WorldErrorCode::InvalidArgument,
        "INVALID_ARGUMENT",
        "WorkflowWorldError",
        format!("{method}: {field} {detail}"),
    )
}

/// A `StreamError` with the status of the response that raised it.
pub(crate) fn stream_error(status: u16, message: String) -> WorldError {
    error(code_of_status(status), "", "StreamError", message)
}

/// A call this World does not serve.
pub(crate) fn unimplemented(method: &str) -> WorldError {
    WorldError {
        name: None,
        ..error(
            WorldErrorCode::Unimplemented,
            "",
            "",
            format!("{method} is not implemented"),
        )
    }
}

/// A request that got no response.
pub(crate) fn failure(kind: FailureKind, message: &str) -> WorldError {
    let (code, sentinel) = match kind {
        FailureKind::Timeout => (WorldErrorCode::DeadlineExceeded, "TIMEOUT"),
        FailureKind::Connect | FailureKind::Transport => (WorldErrorCode::Internal, "TRANSPORT"),
    };
    error(code, sentinel, "WorkflowWorldError", message.to_owned())
}

/// `parseRetryAfter`: whole seconds from a numeric prefix, else the seconds
/// until an HTTP date.
pub(crate) fn parse_retry_after(value: &str, now: Timestamp) -> Option<f64> {
    let digits = value
        .trim_start()
        .bytes()
        .take_while(u8::is_ascii_digit)
        .count();
    if digits > 0 {
        return value.trim_start()[..digits].parse::<f64>().ok();
    }
    let at = parse_http_date(value.trim())?;
    Some(((at - now.0) as f64 / 1000.0).max(0.0))
}

/// The SDK class a status and code map to.
fn classify(
    status: u16,
    code: Option<&str>,
    mitigated: Option<&str>,
    message: String,
) -> WorldError {
    use WorldErrorCode::*;
    let sdk = |sentinel: Option<&str>| {
        error(
            code_of_status(status),
            sentinel.unwrap_or_default(),
            "WorkflowWorldError",
            message.clone(),
        )
    };
    match (status, code) {
        (409, Some("hook-force-claimed")) => error(
            Conflict,
            "hook_force_claimed",
            "HookForceClaimedError",
            message,
        ),
        (409, Some("start-hook-conflict")) => {
            error(Conflict, "hook_conflict", "HookConflictError", message)
        }
        (400, Some("start-hook-admission-rejected")) => sdk(Some("START_HOOK_ADMISSION_REJECTED")),
        (400, Some("start-hook-disabled")) => sdk(Some("START_HOOK_ADMISSION_DISABLED")),
        (409, Some("start-hook-candidate-cancelled")) => {
            sdk(Some("START_HOOK_CANDIDATE_CANCELLED"))
        }
        // The core reads a refused run_started of a running run by this
        // sentinel, as the World adapter reports it.
        (409, Some("run-already-started")) => error(
            Conflict,
            "run_already_started",
            "EntityConflictError",
            message,
        ),
        (409, _) => error(Conflict, "entity_conflict", "EntityConflictError", message),
        (410, Some("stream-expired")) => {
            error(Conflict, "stream-expired", "StreamExpiredError", message)
        }
        (410, _) => error(Conflict, "run_expired", "RunExpiredError", message),
        (412, Some("in-band-superseded")) => error(
            Conflict,
            "in_band_superseded",
            "InBandSupersededError",
            message,
        ),
        (412, _) => error(
            Conflict,
            code.unwrap_or_default(),
            "PreconditionFailedError",
            message,
        ),
        (425, _) => error(TooEarly, "too_early", "TooEarlyError", message),
        (429, _) if mitigated == Some("challenge") => WorldError {
            message: format!("{message} (x-vercel-mitigated=challenge)"),
            ..sdk(Some("TRANSPORT"))
        },
        (429, _) => error(ResourceExhausted, "throttled", "ThrottleError", message),
        _ => sdk(code),
    }
}

/// Reads the fields of an error's body the SDK reads.
fn details(status: u16, code: Option<&str>, record: &Value, error: &mut WorldError) {
    match (status, code) {
        (409, Some("hook-force-claimed")) => {
            let claimed = field(record, "claimedBy");
            let text = |name| {
                claimed
                    .and_then(|claimed| field(claimed, name))
                    .and_then(Value::as_text)
                    .map(str::to_owned)
            };
            let run_id = text("runId").unwrap_or_else(|| "unknown".to_owned());
            error.conflicting_run_id = Some(run_id.into());
            error.claimed_by_hook_id = text("hookId").map(|hook| Box::new(hook.into()));
        }
        (409, Some("start-hook-conflict")) => {
            error.token = field(record, "token")
                .and_then(Value::as_text)
                .map(Into::into);
            if let Some(run) = field(record, "conflictingRunId").and_then(Value::as_text) {
                error.conflicting_run_id = Some(run.to_owned().into());
            }
        }
        (425, Some("lock-not-granted")) => {
            let details = field(record, "details");
            error.retry_at = details
                .and_then(|details| field(details, "retryAt"))
                .and_then(|at| match at {
                    Value::Text(text) => parse_iso(text),
                    other => uint(Some(other)).map(|n| n as i64),
                })
                .map(Timestamp);
            error.lock_handoffs = lock_handoffs(field(record, "lockHandoffs"));
            error.lock_tick = lock_tick(
                field(record, "lockTick").or_else(|| details.and_then(|d| field(d, "lockTick"))),
            )
            .map(Box::new);
        }
        _ => {}
    }
}

/// `decodeLockHandoffs`: the well-formed handoffs, skipping the rest.
pub(crate) fn lock_handoffs(value: Option<&Value>) -> Vec<LockHandoff> {
    let Some(items) = value.and_then(Value::as_array) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            let text = |name| {
                field(item, name)
                    .and_then(Value::as_text)
                    .map(str::to_owned)
            };
            let token = uint(field(item, "fencingToken")).filter(|token| *token > 0)?;
            Some(LockHandoff {
                run_id: text("runId")?.into(),
                correlation_id: text("correlationId")?,
                fencing_token: token,
                workflow_name: text("workflowName"),
                deployment_id: text("deploymentId"),
            })
        })
        .collect()
}

/// `decodeLockTickRef`.
pub(crate) fn lock_tick(value: Option<&Value>) -> Option<LockTickRef> {
    let value = value?;
    let id = field(value, "id")?.as_text()?.to_owned();
    let at = uint(field(value, "at"))?;
    Some(LockTickRef {
        id,
        at: Timestamp(at as i64),
    })
}

/// Decodes an error body: CBOR when the content type says so or there is
/// none, else JSON.
fn body(response: &Response) -> Option<Value> {
    if response.body.is_empty() {
        return None;
    }
    let content_type = response.header("content-type");
    let value = match content_type {
        Some(kind) if kind.contains("application/cbor") => decode(&response.body).ok(),
        Some(_) => serde_json::from_slice(&response.body).ok().map(from_json),
        None => decode(&response.body).ok(),
    }?;
    if !value.is_map() {
        return None;
    }
    // The body's `error` names the refusal, where an entity's is a payload
    // that `normalize` drops as text.
    let named = field(&value, "error")
        .filter(|error| error.is_text())
        .cloned();
    let mut value = normalize(value);
    if let (Some(named), Value::Map(entries)) = (named, &mut value) {
        entries.push((Value::Text("error".into()), named));
    }
    Some(value)
}

fn code_of_status(status: u16) -> WorldErrorCode {
    use WorldErrorCode::*;
    match status {
        400 | 422 => InvalidArgument,
        404 => NotFound,
        409 | 410 | 412 => Conflict,
        425 => TooEarly,
        429 => ResourceExhausted,
        _ => Internal,
    }
}

fn error(code: WorldErrorCode, sentinel: &str, name: &str, message: String) -> WorldError {
    WorldError {
        code,
        message,
        sentinel: sentinel.to_owned(),
        conflicting_run_id: None,
        token: None,
        claimed_by_hook_id: None,
        retry_after: None,
        step_id: None,
        name: (!name.is_empty()).then(|| name.to_owned()),
        retry_at: None,
        lock_tick: None,
        lock_handoffs: Vec::new(),
        seq: None,
        seq_in_band: None,
        status: None,
    }
}
