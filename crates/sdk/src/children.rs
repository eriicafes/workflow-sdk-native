//! Runs a workflow starts, and its waits for them.
//!
//! In workflow code, [`start`](crate::start) starts a child run in a step,
//! so a replay returns the same run. The child records its parent and the
//! first run of its lineage as the `$parentRunId` and `$rootRunId`
//! attributes, and its execution context names the parent as the run to
//! notify when it finishes, as the Workflow SDK's `start()` in a workflow
//! does.
//!
//! A parent waits for its children on its child-run completion hook,
//! whose token is [`COMPLETION_TOKEN_PREFIX`] and the parent's ID, and
//! which every child resumes when it finishes, so waiting holds no worker.
//! The hook is created by the first wait and stays open for the rest of
//! the run. While children are awaited the run reads the newly awaited ones
//! in one step, waits for the payloads finished children resume the hook
//! with, and keeps a timer that reads every awaited child again in case a
//! resume was lost: 5 minutes after the wait starts, then doubling up to 6
//! hours. The hook is created before the children are read, and a child
//! resumes it after its terminal event is recorded, so a resume that finds
//! no hook means the read sees the child finished. Once a child is
//! released, a step reads its outcome. A run that is not a child of the
//! waiting run is read by a step that waits for it.

use std::collections::{BTreeMap, HashMap};
use std::task::{Context, Poll};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use workflow_native_core::protocol::ids::{HookId, RunId, StepId, WaitId};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::worker::{Command, CommandReply, InlinePolicy};

use crate::Error;
use crate::client::{Client, RunOutcome, RunStatus};
use crate::executor::{Key, Replay, encoded, text, with_replay};
use crate::registry::{StepEntry, StepReturn};
use crate::start::{DeploymentId, Retention, StartHook, StartOptions};

/// The prefix of a child-run completion hook's token, which the parent's
/// run ID follows.
pub const COMPLETION_TOKEN_PREFIX: &str = "wkf_child_run_completion:";

/// The attribute naming a child run's parent.
pub(crate) const PARENT_RUN_ID_ATTRIBUTE: &str = "$parentRunId";

/// The attribute naming the first run of a child run's lineage.
pub(crate) const ROOT_RUN_ID_ATTRIBUTE: &str = "$rootRunId";

/// The steps the SDK's own calls schedule, which every [`Registry`]
/// runs.
///
/// [`Registry`]: crate::Registry
pub(crate) static STEPS: [&StepEntry; 4] = [
    &START_CHILD,
    &READ_FINISHED_RUNS,
    &WAIT_FOR_RUN,
    &RUN_STATUS,
];

static START_CHILD: StepEntry = StepEntry {
    name: "step//workflow//start_child",
    max_retries: None,
    run: |input| Box::pin(start_child_step(input)),
};

static READ_FINISHED_RUNS: StepEntry = StepEntry {
    name: "step//workflow//read_finished_runs",
    max_retries: None,
    run: |input| Box::pin(read_finished_runs_step(input)),
};

static WAIT_FOR_RUN: StepEntry = StepEntry {
    name: "step//workflow//wait_for_run",
    max_retries: None,
    run: |input| Box::pin(wait_for_run_step(input)),
};

static RUN_STATUS: StepEntry = StepEntry {
    name: "step//workflow//run_status",
    max_retries: None,
    run: |input| Box::pin(run_status_step(input)),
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

/// Starts a child run of the workflow `name` in a step and returns its ID.
pub(crate) async fn start(
    name: &str,
    input: String,
    options: StartOptions,
) -> Result<RunId, Error> {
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
    let (deployment_id, latest) = match options.deployment {
        DeploymentId::Current => (None, false),
        DeploymentId::Latest => (None, true),
        DeploymentId::Id(id) => (Some(id), false),
    };
    let start = ChildStart {
        workflow_name: name.to_owned(),
        input,
        deployment_id,
        latest,
        attributes: options.attributes,
        allow_reserved_attributes: options.allow_reserved_attributes,
        no_argument_compression: options.no_argument_compression,
        region: options.region,
        hook,
        retain_none: options.retention == Retention::None,
        spec_version: options.spec_version,
        replayed_from_run_id: options.replayed_from_run_id,
    };
    let output = schedule(START_CHILD.name, &start).await?;
    Ok(RunId(crate::devalue::from_str(&output)?))
}

/// Waits for `run_id` to finish and returns its output as devalue text, or
/// the error it failed with. `child` says that the run waiting started it.
pub(crate) async fn wait(run_id: &RunId, child: bool) -> Result<String, Error> {
    if child {
        std::future::poll_fn(
            |cx| match with_replay(|replay| replay.child_released(run_id, cx)) {
                Some(true) => Poll::Ready(()),
                _ => Poll::Pending,
            },
        )
        .await;
    }
    schedule(WAIT_FOR_RUN.name, &run_id.0).await
}

/// Reads a run's status in a step, so a replay reads the same one.
pub(crate) async fn status(run_id: &RunId) -> Result<RunStatus, Error> {
    let output = schedule(RUN_STATUS.name, &run_id.0).await?;
    let status: String = crate::devalue::from_str(&output)?;
    Ok(match status.as_str() {
        "pending" => RunStatus::Pending,
        "running" => RunStatus::Running,
        "completed" => RunStatus::Completed,
        "failed" => RunStatus::Failed,
        _ => RunStatus::Cancelled,
    })
}

async fn run_status_step(input: String) -> StepReturn {
    let returned = async {
        let run_id: String = crate::devalue::from_str(&input)?;
        let world = crate::step::world()
            .ok_or_else(|| Error::new("the status step runs outside a step"))?;
        Client::from_arc(world)
            .run::<()>(run_id)
            .read_status()
            .await
    }
    .await;
    match returned {
        Ok(status) => crate::__private::step_ok(match status {
            RunStatus::Pending => "pending",
            RunStatus::Running => "running",
            RunStatus::Completed => "completed",
            RunStatus::Failed => "failed",
            RunStatus::Cancelled => "cancelled",
        }),
        Err(error) => StepReturn::Err(error),
    }
}

/// Schedules one of the SDK's steps inline and waits for its output.
async fn schedule<T: Serialize + ?Sized>(name: &str, input: &T) -> Result<String, Error> {
    let command = Command::ScheduleStep {
        name: name.to_owned(),
        input: encoded(crate::devalue::to_string(input)?),
        inline: InlinePolicy::Always,
        input_error: None,
    };
    let step = with_replay(|replay| {
        if let Some(lost) = replay.lease_lost() {
            return Some(Err(lost));
        }
        match replay.command(command) {
            Some(CommandReply::StepScheduled { step_id }) => Some(Ok(step_id)),
            _ => None,
        }
    })
    .flatten();
    let step = match step {
        Some(Ok(step)) => step,
        Some(Err(lost)) => return Err(lost),
        None => {
            crate::api::halt().await;
            unreachable!("a halted replay never resumes")
        }
    };
    let result = std::future::poll_fn(|cx| {
        match with_replay(|replay| replay.step_result(&step, cx)).flatten() {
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
/// attempt creates the same run.
async fn start_child_step(input: String) -> StepReturn {
    let returned = async {
        let start: ChildStart = crate::devalue::from_str(&input)?;
        let step = crate::step::metadata()
            .ok_or_else(|| Error::new("the start step runs outside a step"))?;
        let world =
            crate::step::world().ok_or_else(|| Error::new("the start step runs outside a step"))?;
        let mut options = StartOptions {
            deployment: match (start.latest, start.deployment_id) {
                (true, _) => DeploymentId::Latest,
                (false, Some(id)) => DeploymentId::Id(id),
                (false, None) => DeploymentId::Current,
            },
            retention: if start.retain_none {
                Retention::None
            } else {
                Retention::Default
            },
            attributes: start.attributes,
            allow_reserved_attributes: start.allow_reserved_attributes,
            no_argument_compression: start.no_argument_compression,
            region: start.region,
            hook: None,
            spec_version: start.spec_version,
            replayed_from_run_id: start.replayed_from_run_id,
        };
        if let Some(hook) = start.hook {
            let mut settled = StartHook::new(hook.token);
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
            .start_child_text(&start.workflow_name, start.input, options, lineage)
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
        let run_ids: Vec<String> = crate::devalue::from_str(&input)?;
        let world =
            crate::step::world().ok_or_else(|| Error::new("the read step runs outside a step"))?;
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

/// Waits for a run to finish and returns its output. Its failure and its
/// cancellation fail the step without a retry.
async fn wait_for_run_step(input: String) -> StepReturn {
    let returned = async {
        let run_id: String = crate::devalue::from_str(&input)?;
        let world =
            crate::step::world().ok_or_else(|| Error::new("the wait step runs outside a step"))?;
        Client::from_arc(world).run::<()>(run_id).outcome().await
    }
    .await;
    match returned {
        Ok(RunOutcome::Completed(text)) => StepReturn::Ok(text),
        Ok(RunOutcome::Failed(error)) => StepReturn::Err(error.into_fatal()),
        Err(error) => StepReturn::Err(error),
    }
}

/// A run's waits for its children.
#[derive(Default)]
pub(crate) struct ChildRuns {
    /// The awaited children, true while one is not released, and their
    /// order of first wait.
    waiting: HashMap<RunId, bool>,
    order: Vec<RunId>,
    /// The children awaited since the last read.
    to_check: Vec<RunId>,
    /// Set while the loop waits for children, `parked` while it waits for
    /// a payload or the timer, and `nudged` when a child is awaited while
    /// it is parked. `busy` guards against re-entry.
    running: bool,
    parked: bool,
    nudged: bool,
    busy: bool,
    /// The completion hook, once created; `registered` once its creation is
    /// recorded. `conflicted` is set when the hook cannot be used, after
    /// which every wait is over at once.
    hook: Option<HookId>,
    registered: bool,
    conflicted: bool,
    /// The read in flight.
    check: Option<StepId>,
    /// The open timer, and the number of timers that fired in this wait.
    safety: Option<WaitId>,
    safety_index: u32,
}

/// How long the n-th timer of a wait runs: 5 minutes, then doubling,
/// capped at 6 hours.
fn safety_check_delay(n: u32) -> Duration {
    let cap = Duration::from_secs(6 * 60 * 60);
    if n >= 7 {
        return cap;
    }
    (Duration::from_secs(5 * 60) * (1 << n)).min(cap)
}

impl Replay {
    /// Reports whether the wait for `child` is over, starting it on the
    /// first call and registering the waker otherwise.
    pub(crate) fn child_released(&self, child: &RunId, cx: &Context<'_>) -> bool {
        let start = {
            let mut runs = self.children.borrow_mut();
            if !runs.waiting.contains_key(child) {
                if runs.conflicted {
                    return true;
                }
                runs.waiting.insert(child.clone(), true);
                runs.order.push(child.clone());
                runs.to_check.push(child.clone());
                if runs.parked {
                    // A parked loop takes the new child once the workflow
                    // waits, so children awaited together are read together.
                    runs.nudged = true;
                    false
                } else if !runs.running {
                    runs.running = true;
                    true
                } else {
                    false
                }
            } else {
                false
            }
        };
        if start {
            self.children_start();
            self.children_progress();
        }
        let released = !self
            .children
            .borrow()
            .waiting
            .get(child)
            .copied()
            .unwrap_or(false);
        if !released {
            self.register(Key::Child(child.clone()), cx);
        }
        released
    }

    /// Creates the completion hook on the first loop.
    fn children_start(&self) {
        if self.children.borrow().hook.is_some() {
            return;
        }
        let command = Command::CreateHook {
            token: Some(format!("{COMPLETION_TOKEN_PREFIX}{}", self.run.run_id.0)),
            metadata: None,
            webhook: false,
            force: false,
            system: true,
            token_retention_until: None,
        };
        let Some(CommandReply::HookCreated { hook_id, .. }) = self.command(command) else {
            self.children_fail();
            return;
        };
        self.children.borrow_mut().hook = Some(hook_id.clone());
        // The children are read once the hook is recorded, so the workflow
        // waits on its creation.
        let created = self
            .hooks
            .borrow()
            .get(&hook_id)
            .is_some_and(|hook| hook.created);
        if !created {
            self.command(Command::AwaitHookCreation { hook_id });
        }
    }

    /// Lets a parked loop take the children awaited since it parked, before
    /// the workflow waits.
    pub(crate) fn children_before_wait(&self) {
        let nudged = {
            let mut runs = self.children.borrow_mut();
            let nudged = runs.nudged;
            if nudged {
                runs.nudged = false;
                runs.parked = false;
            }
            nudged
        };
        if nudged {
            self.children_progress();
        }
    }

    /// Runs the loop as far as the applied jobs allow.
    pub(crate) fn children_progress(&self) {
        {
            let mut runs = self.children.borrow_mut();
            if runs.busy || (runs.hook.is_none() && !runs.running) {
                return;
            }
            runs.busy = true;
        }
        self.children_advance();
        self.children.borrow_mut().busy = false;
        self.children_wake();
    }

    fn children_advance(&self) {
        let fired = {
            let runs = self.children.borrow();
            runs.safety
                .as_ref()
                .is_some_and(|wait| self.waits.borrow().contains_key(wait))
        };
        if fired {
            // A timer that fires while the loop waits reads every awaited
            // child again. One that fires at another time is dropped.
            let mut runs = self.children.borrow_mut();
            if runs.running && runs.parked {
                runs.safety_index += 1;
                runs.parked = false;
                let again: Vec<_> = runs
                    .order
                    .iter()
                    .filter(|child| runs.waiting[*child])
                    .cloned()
                    .collect();
                runs.to_check.extend(again);
            }
            runs.safety = None;
        }
        // A payload wakes the parked loop.
        if self.children.borrow().parked && self.hook_payloads() > 0 {
            self.children.borrow_mut().parked = false;
        }
        loop {
            let (running, parked) = {
                let runs = self.children.borrow();
                (runs.running, runs.parked)
            };
            if !running || parked {
                return;
            }
            let (registered, hook) = {
                let runs = self.children.borrow();
                (runs.registered, runs.hook.clone())
            };
            let Some(hook) = hook else { return };
            if !registered {
                // The hook's registration arrives as its creation or
                // conflict job.
                let (created, conflict) = self
                    .hooks
                    .borrow()
                    .get(&hook)
                    .map_or((false, false), |state| {
                        (state.created, state.conflict.is_some())
                    });
                if conflict {
                    self.children_fail();
                    return;
                }
                if !created {
                    return;
                }
                let mut runs = self.children.borrow_mut();
                runs.registered = true;
                if runs.safety.is_none() {
                    runs.safety_index = 0;
                }
                continue;
            }
            let check = self.children.borrow().check.clone();
            if let Some(check) = check {
                let Some(result) = self.steps.borrow_mut().remove(&check) else {
                    return;
                };
                self.children.borrow_mut().check = None;
                let finished = result.ok().and_then(|output| {
                    crate::devalue::from_str::<Vec<String>>(&text(&output)).ok()
                });
                match finished {
                    Some(finished) => {
                        for child in finished {
                            self.children_release(&RunId(child));
                        }
                    }
                    None => {
                        // The read failed for good: every waiting child reads
                        // its own outcome, which reports any error of its own.
                        let mut runs = self.children.borrow_mut();
                        runs.to_check.clear();
                        drop(runs);
                        self.children_release_all();
                        self.children_stop();
                        return;
                    }
                }
                continue;
            }
            if !self
                .children
                .borrow()
                .waiting
                .values()
                .any(|waiting| *waiting)
            {
                self.children_stop();
                return;
            }
            let to_check = std::mem::take(&mut self.children.borrow_mut().to_check);
            if !to_check.is_empty() {
                let ids: Vec<&str> = to_check.iter().map(|id| id.0.as_str()).collect();
                let input = crate::devalue::to_string(&ids).expect("run IDs encode");
                let command = Command::ScheduleStep {
                    name: READ_FINISHED_RUNS.name.to_owned(),
                    input: encoded(input),
                    inline: InlinePolicy::Always,
                    input_error: None,
                };
                let Some(CommandReply::StepScheduled { step_id }) = self.command(command) else {
                    self.children_release_all();
                    self.children_stop();
                    return;
                };
                self.children.borrow_mut().check = Some(step_id);
                continue;
            }
            if let Some(payload) = self.hook_payload(&hook) {
                #[derive(Deserialize)]
                #[serde(rename_all = "camelCase")]
                struct Completion {
                    run_id: String,
                }
                match crate::devalue::from_str::<Completion>(&text(&payload)) {
                    Ok(completion) => self.children_release(&RunId(completion.run_id)),
                    Err(_) => {
                        self.children_fail();
                        return;
                    }
                }
                continue;
            }
            if self.children.borrow().safety.is_none() {
                let index = self.children.borrow().safety_index;
                let until =
                    Timestamp(self.now.get().0 + safety_check_delay(index).as_millis() as i64);
                if let Some(CommandReply::WaitScheduled { wait_id }) =
                    self.command(Command::Sleep { until })
                {
                    self.children.borrow_mut().safety = Some(wait_id);
                }
            }
            self.children.borrow_mut().parked = true;
        }
    }

    /// The number of payloads the completion hook holds.
    fn hook_payloads(&self) -> usize {
        let Some(hook) = self.children.borrow().hook.clone() else {
            return 0;
        };
        self.hooks
            .borrow()
            .get(&hook)
            .map_or(0, |state| state.payloads.len())
    }

    fn hook_payload(
        &self,
        hook: &HookId,
    ) -> Option<workflow_native_core::protocol::payload::EncodedValue> {
        self.hooks
            .borrow_mut()
            .get_mut(hook)
            .and_then(|state| state.payloads.pop_front())
    }

    fn children_release(&self, child: &RunId) {
        if let Some(waiting) = self.children.borrow_mut().waiting.get_mut(child) {
            *waiting = false;
        }
    }

    fn children_release_all(&self) {
        let mut runs = self.children.borrow_mut();
        for waiting in runs.waiting.values_mut() {
            *waiting = false;
        }
    }

    /// Ends the loop. The hook stays open, but nothing looks for its
    /// payloads until the next loop.
    fn children_stop(&self) {
        let mut runs = self.children.borrow_mut();
        runs.running = false;
        runs.parked = false;
        runs.nudged = false;
    }

    /// Stops using the hook: every wait, current and later, is over at
    /// once, and each child's outcome is read by its own step.
    fn children_fail(&self) {
        self.children.borrow_mut().conflicted = true;
        self.children.borrow_mut().to_check.clear();
        self.children_release_all();
        self.children_stop();
    }

    /// Wakes the children whose wait is over.
    fn children_wake(&self) {
        let released: Vec<RunId> = self
            .children
            .borrow()
            .waiting
            .iter()
            .filter(|(_, waiting)| !**waiting)
            .map(|(child, _)| child.clone())
            .collect();
        for child in released {
            self.wake(&Key::Child(child));
        }
    }
}
