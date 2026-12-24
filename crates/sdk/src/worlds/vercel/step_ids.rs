//! The steps a pushed delivery ran, which the flow route's response names
//! in `x-vercel-internal-workflow-step-ids`, as world-vercel's
//! `recordStepExecution` collects them, so Vercel's request logs tie each
//! step to the invocation that ran it.

use std::future::Future;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;

/// The response header that names the steps.
pub(super) const HEADER: &str = "x-vercel-internal-workflow-step-ids";

/// The most steps the header names, as world-vercel's
/// `MAX_WORKFLOW_STEP_IDS`, which bounds the request logs' cardinality.
pub(super) const MAX_STEP_IDS: usize = 10;

/// What one pushed request collects.
#[derive(Default)]
struct Invocation {
    /// Whether the message it runs is an orchestrator's, whose inline steps
    /// are collected; a step message's step is named by the message.
    collect: AtomicBool,
    /// The steps, in the order they first ran.
    step_ids: Mutex<Vec<String>>,
}

tokio::task_local! {
    static INVOCATION: Invocation;
}

/// Runs a pushed request's handling, then names the steps it ran on its
/// response.
pub(super) async fn collect(
    handle: impl Future<Output = http::Response<Bytes>>,
) -> http::Response<Bytes> {
    let (mut response, step_ids) = INVOCATION
        .scope(Invocation::default(), async {
            let response = handle.await;
            let step_ids =
                INVOCATION.with(|invocation| std::mem::take(&mut *lock(&invocation.step_ids)));
            (response, step_ids)
        })
        .await;
    if !step_ids.is_empty()
        && let Ok(json) = serde_json::to_string(&step_ids)
        && let Ok(value) = http::HeaderValue::from_str(&json)
    {
        response.headers_mut().insert(HEADER, value);
    }
    response
}

/// Sets whether the request's message is one whose steps are collected:
/// any but a step's own message.
pub(super) fn collect_for(step_message: bool) {
    let _ = INVOCATION.try_with(|invocation| {
        invocation.collect.store(!step_message, Ordering::SeqCst);
    });
}

/// Records that `step_id` runs in the request being handled, when it
/// collects and has room.
pub(super) fn record(step_id: &str) {
    let _ = INVOCATION.try_with(|invocation| {
        if !invocation.collect.load(Ordering::SeqCst) {
            return;
        }
        let mut step_ids = lock(&invocation.step_ids);
        if step_ids.len() < MAX_STEP_IDS && !step_ids.iter().any(|id| id == step_id) {
            step_ids.push(step_id.to_owned());
        }
    });
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok() -> http::Response<Bytes> {
        http::Response::new(Bytes::new())
    }

    #[tokio::test]
    async fn an_orchestrator_request_names_its_steps_once_each_up_to_ten() {
        let response = collect(async {
            collect_for(false);
            record("step-a");
            record("step-b");
            record("step-a");
            for n in 0..20 {
                record(&format!("step-{n}"));
            }
            ok()
        })
        .await;
        let header = response.headers()[HEADER].to_str().unwrap();
        let ids: Vec<String> = serde_json::from_str(header).unwrap();
        assert_eq!(ids.len(), MAX_STEP_IDS);
        assert_eq!(&ids[..3], ["step-a", "step-b", "step-0"]);
    }

    #[tokio::test]
    async fn a_step_request_and_one_that_ran_no_step_name_none() {
        let response = collect(async {
            collect_for(true);
            record("step-a");
            ok()
        })
        .await;
        assert!(response.headers().get(HEADER).is_none());
        let response = collect(async {
            collect_for(false);
            ok()
        })
        .await;
        assert!(response.headers().get(HEADER).is_none());
        // Outside a request, nothing is recorded.
        record("step-a");
    }
}
