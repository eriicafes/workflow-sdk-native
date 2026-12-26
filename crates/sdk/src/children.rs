//! Runs a workflow starts, and its waits for them.
//!
//! In workflow code, [`start`](crate::start) starts a child run in a step,
//! scheduled at the call as a step function's call is, so a replay returns
//! the same run. The child records its parent and the
//! first run of its lineage as the `$parentRunId` and `$rootRunId`
//! attributes, and its execution context names the parent as the run to
//! notify when it finishes, as the Workflow SDK's `start()` in a workflow
//! does.
//!
//! Workflow code awaits a run's value with the core's `AwaitChildRun`. A
//! child is awaited on the parent's child-run completion hook, whose token
//! is [`COMPLETION_TOKEN_PREFIX`] and the parent's ID, and which every
//! child resumes when it finishes, so waiting holds no worker; the core
//! creates the hook, reads finished children with the built-in step the
//! Workflow SDK names `Run.readFinishedRunIds`, keeps the safety timer, and
//! reads a released child's value with its step `Run#readReturnValue`, as it
//! reads any other run's at once. The SDK runs those two steps.

use std::collections::BTreeMap;
use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::worker::{
    Command, CommandReply, READ_FINISHED_RUNS_STEP, READ_RETURN_VALUE_STEP,
};

use crate::Error;
use crate::argument_streams::{ArgumentStreams, ChildStream};
use crate::builtin_steps::BUILTIN_STEPS;
use crate::client::{Client, RunOutcome};
use crate::executor::{text, with_replay};
use crate::reader::Binding;
use crate::registry::{StepEntry, StepReturn};
use crate::start::{DeploymentId, RunRetention, StartHookOptions, StartOptions};

/// The prefix of a child-run completion hook's token, which the parent's
/// run ID follows.
pub const COMPLETION_TOKEN_PREFIX: &str =
    workflow_sdk_rs_core::protocol::worker::CHILD_RUN_COMPLETION_TOKEN_PREFIX;

/// The attribute naming a child run's parent.
pub(crate) const PARENT_RUN_ID_ATTRIBUTE: &str = "$parentRunId";

/// The attribute naming the first run of a child run's lineage.
pub(crate) const ROOT_RUN_ID_ATTRIBUTE: &str = "$rootRunId";

#[linkme::distributed_slice(BUILTIN_STEPS)]
static START_CHILD: StepEntry = StepEntry {
    name: "step//workflow//start_child",
    max_retries: None,
    run: |input| Box::pin(start_child_step(input)),
};

#[linkme::distributed_slice(BUILTIN_STEPS)]
static READ_FINISHED_RUNS: StepEntry = StepEntry {
    name: READ_FINISHED_RUNS_STEP,
    max_retries: None,
    run: |input| Box::pin(read_finished_runs_step(input)),
};

#[linkme::distributed_slice(BUILTIN_STEPS)]
static READ_RETURN_VALUE: StepEntry = StepEntry {
    name: READ_RETURN_VALUE_STEP,
    max_retries: None,
    run: |input| Box::pin(read_return_value_step(input)),
};

/// A child run's start, as the start step takes it.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChildStart {
    workflow_name: String,
    /// The child's argument list as devalue text.
    input: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deployment_id: Option<String>,
    #[serde(default)]
    latest: bool,
    #[serde(default)]
    attributes: BTreeMap<String, String>,
    #[serde(default)]
    allow_reserved_attributes: bool,
    #[serde(default)]
    no_argument_compression: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    region: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hook: Option<ChildHook>,
    #[serde(default)]
    retain_none: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    spec_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replayed_from_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    allow_speculative_decisions: Option<bool>,
    /// The streams of the parent the input's handles name copies of.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    streams: Vec<ChildStream>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChildHook {
    token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min_retention_ms: Option<u64>,
    /// The hook's metadata as devalue text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metadata: Option<String>,
}

/// Starts a child run of the workflow `name` in a step, scheduled at once,
/// and returns the future of its ID. The step copies `streams`, streams of
/// the starting run, into the child once it creates it.
pub(crate) fn start(
    name: &str,
    input: String,
    streams: Vec<ChildStream>,
    options: StartOptions,
) -> impl Future<Output = Result<RunId, Error>> + Send + 'static {
    let scheduled = child_start(name, input, streams, options)
        .map(|start| crate::builtin_steps::schedule(START_CHILD.name, &start));
    async move {
        let output = scheduled?.await?;
        Ok(RunId(crate::devalue::from_str(&output)?))
    }
}

/// A child run's start as the start step takes it.
fn child_start(
    name: &str,
    input: String,
    streams: Vec<ChildStream>,
    options: StartOptions,
) -> Result<ChildStart, Error> {
    let hook = match options.hook {
        Some(hook) => {
            let settled = hook.settle()?;
            Some(ChildHook {
                token: settled.token,
                min_retention_ms: settled.min_retention.map(|d| d.as_millis() as u64),
                metadata: settled.metadata,
            })
        }
        None => None,
    };
    let (deployment_id, latest) = match options.deployment_id {
        DeploymentId::Current => (None, false),
        DeploymentId::Latest => (None, true),
        DeploymentId::Id(id) => (Some(id), false),
    };
    Ok(ChildStart {
        workflow_name: name.to_owned(),
        input,
        deployment_id,
        latest,
        attributes: options.attributes,
        allow_reserved_attributes: options.allow_reserved_attributes,
        no_argument_compression: !options.compress_arguments,
        region: options.region,
        hook,
        retain_none: options.retention == RunRetention::None,
        spec_version: options.spec_version,
        replayed_from_run_id: options.replayed_from_run_id,
        namespace: options.namespace,
        allow_speculative_decisions: options.allow_speculative_decisions,
        streams,
    })
}

/// Waits for `run_id` to finish and returns its output as devalue text, or
/// the error it failed with. `child` says that the run waiting started it.
pub(crate) async fn wait(run_id: &RunId, child: bool) -> Result<String, Error> {
    let command = Command::AwaitChildRun {
        run_id: run_id.clone(),
        child,
    };
    let awaited = with_replay(|replay| match replay.command(command) {
        Some(CommandReply::ChildRunAwaited { await_id }) => Some(await_id),
        _ => None,
    })
    .flatten();
    let Some(await_id) = awaited else {
        crate::api::halt().await;
        unreachable!("a halted replay never resumes")
    };
    let result = std::future::poll_fn(|cx| {
        match with_replay(|replay| replay.run_awaited(&await_id, cx)).flatten() {
            Some(result) => Poll::Ready(result),
            None => Poll::Pending,
        }
    })
    .await;
    result
        .map(|output| text(&output))
        .map_err(|error| Error::from_devalue(&text(&error)))
}

/// Creates a child run, with the ID its step's ID gives it, so every
/// attempt creates the same run. Once the run is created, it copies the
/// parent's streams the input names into it in the background, continuing
/// the copies an earlier attempt made.
async fn start_child_step(input: String) -> StepReturn {
    let returned = async {
        let start: ChildStart = crate::devalue::from_str(&input)?;
        let step = crate::step::get_step_metadata()
            .ok_or_else(|| Error::new("internal error: a built-in step ran outside a step"))?;
        let scope = crate::step::scope()
            .ok_or_else(|| Error::new("internal error: a built-in step ran outside a step"))?;
        let world = scope.world.clone();
        let streams = ArgumentStreams::of_children(&Binding::of_step(&scope), start.streams);
        let mut options = StartOptions {
            deployment_id: match (start.latest, start.deployment_id) {
                (true, _) => DeploymentId::Latest,
                (false, Some(id)) => DeploymentId::Id(id),
                (false, None) => DeploymentId::Current,
            },
            retention: if start.retain_none {
                RunRetention::None
            } else {
                RunRetention::Default
            },
            attributes: start.attributes,
            allow_reserved_attributes: start.allow_reserved_attributes,
            compress_arguments: !start.no_argument_compression,
            region: start.region,
            hook: None,
            spec_version: start.spec_version,
            replayed_from_run_id: start.replayed_from_run_id,
            namespace: start.namespace,
            allow_speculative_decisions: start.allow_speculative_decisions,
        };
        if let Some(hook) = start.hook {
            let mut settled = StartHookOptions::new(hook.token);
            if let Some(ms) = hook.min_retention_ms {
                settled = settled.min_retention(Duration::from_millis(ms));
            }
            options.hook = Some(settled.with_metadata_text(hook.metadata));
        }
        let lineage = Lineage {
            run_id: RunId(format!(
                "wrun_{}",
                step.step_id.strip_prefix("step_").unwrap_or(&step.step_id)
            )),
            parent: step.run_id,
            root: step.root_run_id,
        };
        Client::from_arc(world)
            .start_child_text(&start.workflow_name, start.input, options, lineage, streams)
            .await
    }
    .await;
    match returned {
        Ok(run_id) => crate::__private::step_ok(&run_id.0),
        Err(error) => StepReturn::Err(error),
    }
}

/// What a child run records of its lineage.
pub(crate) struct Lineage {
    /// The child's ID before the World tags it.
    pub(crate) run_id: RunId,
    pub(crate) parent: String,
    pub(crate) root: String,
}

/// Reports which of the runs have finished, in their order. A run that
/// cannot be found is reported as finished, so reading its outcome reports
/// it.
async fn read_finished_runs_step(input: String) -> StepReturn {
    let returned = async {
        let run_ids: Vec<String> =
            workflow_sdk_rs_core::devalue::read_finished_runs_ids(input.as_bytes())
                .ok_or_else(|| Error::new("internal error: the step's input names no runs"))?;
        let world = crate::step::world()
            .ok_or_else(|| Error::new("internal error: a built-in step ran outside a step"))?;
        let client = Client::from_arc(world);
        let reads = run_ids.iter().map(|id| client.run_finished(id));
        let finished = crate::future::join_all(reads).await;
        let mut ids = Vec::new();
        for (id, finished) in run_ids.iter().zip(finished) {
            if finished? {
                ids.push(id.clone());
            }
        }
        Ok::<_, Error>(ids)
    }
    .await;
    match returned {
        Ok(ids) => crate::__private::step_ok(&ids),
        Err(error) => StepReturn::Err(error),
    }
}

/// Waits for a run to finish and returns its output. Its failure, as a
/// `WorkflowRunFailedError`, and its cancellation fail the step without a
/// retry.
async fn read_return_value_step(input: String) -> StepReturn {
    let returned = async {
        let run_id = workflow_sdk_rs_core::devalue::read_return_value_run_id(input.as_bytes())
            .ok_or_else(|| Error::new("internal error: the step's input names no run"))?;
        let world = crate::step::world()
            .ok_or_else(|| Error::new("internal error: a built-in step ran outside a step"))?;
        let outcome = Client::from_arc(world.clone())
            .get_run::<()>(run_id.clone())
            .outcome()
            .await?;
        let text = match outcome {
            RunOutcome::Completed(text) => text,
            ended => {
                let error = ended.into_error(&run_id).unwrap_or_else(|| {
                    Error::new("internal error: a run both completed and failed")
                });
                return Ok(Err(error.into_fatal()));
            }
        };
        // The handles of the run's streams its output holds are copied into
        // the waiting run, as a step's return value copies them.
        let source = Binding {
            world,
            run_id: RunId(run_id),
            deployment_id: None,
        };
        Ok::<_, Error>(Ok(crate::__private::step_returned_text(&text, &source)?))
    }
    .await;
    match returned {
        Ok(Ok(text)) => StepReturn::Ok(text),
        Ok(Err(error)) | Err(error) => StepReturn::Err(error),
    }
}
