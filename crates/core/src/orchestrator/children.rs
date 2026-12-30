//! Awaiting runs: the Workflow SDK's `run.returnValue` in workflow code, as
//! one command.
//!
//! A run the workflow started is awaited on the workflow's child-run
//! completion hook, whose token is [`CHILD_RUN_COMPLETION_TOKEN_PREFIX`]
//! and the workflow's run ID, and which every child resumes with
//! `{ runId, status }` once its end is recorded, so the wait holds no
//! worker. The first await creates the hook, which stays open for the rest
//! of the run. While children are awaited, the core reads the newly
//! awaited ones in one step ([`READ_FINISHED_RUNS_STEP`]), waits for the
//! payloads finished children resume the hook with, and keeps a wait that
//! reads every awaited child again in case a resume was lost: 5 minutes
//! after the wait starts, then doubling up to 6 hours. The hook's creation
//! is recorded before the children are read, and a child resumes it after
//! its end is recorded, so a resume that finds no hook means the read sees
//! the child finished. A hook another run holds, or a read that fails for
//! good, ends every wait at once. This is the SDK's dispatcher
//! (`child-run-completion.ts`), and every replay drives it identically:
//! it is a function of the commands the workflow sends and the jobs the
//! log holds.
//!
//! Once a child is released, and for any other run at once, the core reads
//! the run's return value with [`READ_RETURN_VALUE_STEP`] and hands the
//! workflow its outcome as [`Job::ChildRunCompleted`] or
//! [`Job::ChildRunFailed`].
//!
//! The hook's jobs, the read's and the safety wait's are the core's own:
//! it applies them where the log holds them, between the replays of the
//! jobs before and after them, so the workflow runs on the jobs before
//! each first, as the SDK's events consumer orders them. While the hook is
//! open the replays hand the workflow one job at a time.
//!
//! [`Job::ChildRunCompleted`]: crate::protocol::worker::Job::ChildRunCompleted
//! [`Job::ChildRunFailed`]: crate::protocol::worker::Job::ChildRunFailed

use crate::hash::HashMap;
use std::collections::VecDeque;

use super::OrchestratorDelivery;
use crate::devalue;
use crate::protocol::event::{Event, EventKind};
use crate::protocol::ids::{HookId, RunId, StepId, WaitId};
use crate::protocol::payload::EncodedValue;
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{
    CHILD_RUN_COMPLETION_TOKEN_PREFIX, Command, CommandReply, InlinePolicy,
    READ_FINISHED_RUNS_STEP, READ_RETURN_VALUE_STEP,
};

/// The first safety wait of a wait for children: 5 minutes.
const SAFETY_CHECK_FIRST_MS: i64 = 5 * 60 * 1000;
/// The longest safety wait: 6 hours.
const SAFETY_CHECK_MAX_MS: i64 = 6 * 60 * 60 * 1000;

/// A pass's waits for runs, rebuilt by every replay from its start.
#[derive(Default)]
pub(super) struct Children {
    /// The awaited children, in the order of their first await, each true
    /// while it is not released.
    waiting: Vec<(RunId, bool)>,
    /// The children awaited since the last read.
    to_check: Vec<RunId>,
    /// Set while the loop waits for children, `parked` while it waits for
    /// a payload or the safety wait, and `nudged` when a child is awaited
    /// while it is parked.
    running: bool,
    parked: bool,
    nudged: bool,
    /// The completion hook, once created; `registered` once its creation
    /// is applied. `conflicted` is set when the hook cannot be used, after
    /// which every wait is over at once.
    hook: Option<HookId>,
    created: bool,
    conflict: bool,
    registered: bool,
    conflicted: bool,
    /// The hook's payloads not yet taken, as devalue text.
    payloads: VecDeque<Vec<u8>>,
    /// How many of the log's jobs the pass had taken when the loop last
    /// looked for a payload.
    looked: usize,
    /// The read in flight, and its result once applied: the IDs of the
    /// finished runs, or none when it failed.
    check: Option<StepId>,
    checked: Option<Option<Vec<String>>>,
    /// The open safety wait, whether it fired, and how many fired in this
    /// wait.
    safety: Option<WaitId>,
    safety_fired: bool,
    safety_index: u32,
    /// The steps that read a released child's value, by child.
    reads: HashMap<StepId, RunId>,
}

/// What a job of the log is to the waits for runs.
pub(super) enum ChildJob {
    /// Not theirs.
    None,
    /// The core's own: the completion hook's, the read's or the safety
    /// wait's.
    Own,
    /// The read of an awaited run's value, for the await it names.
    Value(String),
}

impl Children {
    /// Reports whether the workflow awaits a child it has not been
    /// released from, so the completion hook waits on its next payload.
    pub(super) fn awaits_child(&self) -> bool {
        self.waiting.iter().any(|(_, open)| *open)
    }

    /// Reports whether the waits take the next payload of the hook `id`.
    pub(super) fn observes(&self, id: &str) -> bool {
        self.parked && self.hook.as_ref().is_some_and(|hook| hook.0 == id)
    }

    /// Reports whether the completion hook is `id`.
    pub(super) fn completes_on(&self, id: &str) -> bool {
        self.hook.as_ref().is_some_and(|hook| hook.0 == id)
    }

    /// Reports whether the waits may take `event` of the completion hook,
    /// which landed behind only the first `before` jobs the pass took, after
    /// all of them: a payload the loop has not looked for since, which it
    /// finds at its next look all the same.
    pub(super) fn admits_below(&self, event: &Event, before: usize) -> bool {
        matches!(event.kind, EventKind::HookReceived(_)) && self.looked <= before
    }

    /// Notes that `late` jobs joined those the pass took, below some of them.
    pub(super) fn jobs_joined(&mut self, late: usize) {
        self.looked += late;
    }

    /// What the job with `correlation_id` is to the waits.
    pub(super) fn job(&self, correlation_id: &str) -> ChildJob {
        if self
            .hook
            .as_ref()
            .is_some_and(|hook| hook.0 == correlation_id)
            || self
                .check
                .as_ref()
                .is_some_and(|step| step.0 == correlation_id)
            || self
                .safety
                .as_ref()
                .is_some_and(|wait| wait.0 == correlation_id)
        {
            return ChildJob::Own;
        }
        match self.reads.get(&StepId(correlation_id.to_owned())) {
            Some(child) => ChildJob::Value(child.0.clone()),
            None => ChildJob::None,
        }
    }

    fn release_all(&mut self) -> Vec<RunId> {
        let mut released = Vec::new();
        for (child, waiting) in &mut self.waiting {
            if *waiting {
                *waiting = false;
                released.push(child.clone());
            }
        }
        released
    }

    fn release(&mut self, child: &str) -> Option<RunId> {
        let (child, waiting) = self
            .waiting
            .iter_mut()
            .find(|(id, waiting)| id.0 == child && *waiting)?;
        *waiting = false;
        Some(child.clone())
    }

    fn stop(&mut self) {
        self.running = false;
        self.parked = false;
        self.nudged = false;
    }

    /// Stops using the hook: every wait, current and later, is over.
    fn fail(&mut self) -> Vec<RunId> {
        self.conflicted = true;
        self.to_check.clear();
        let released = self.release_all();
        self.stop();
        released
    }
}

/// How long the n-th safety wait of a wait for children runs: 5 minutes,
/// then doubling, capped at 6 hours.
fn safety_check_delay(index: u32) -> i64 {
    if index >= 7 {
        return SAFETY_CHECK_MAX_MS;
    }
    (SAFETY_CHECK_FIRST_MS << index).min(SAFETY_CHECK_MAX_MS)
}

impl OrchestratorDelivery {
    /// The token of the hook the workflow's waits for child runs take their
    /// completions from, as the SDK's `childRunCompletionToken`.
    pub(super) fn completion_token(&self) -> String {
        format!("{CHILD_RUN_COMPLETION_TOKEN_PREFIX}{}", self.run().run_id.0)
    }

    fn children(&mut self) -> &mut Children {
        &mut self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass")
            .children
    }

    /// Answers `AwaitChildRun`.
    pub(super) fn await_child_run(
        &mut self,
        run_id: RunId,
        child: bool,
    ) -> Result<CommandReply, String> {
        if !child {
            let Some(step) = self.read_value(&run_id, false)? else {
                return self.stopped_reply();
            };
            return Ok(CommandReply::ChildRunAwaited { await_id: step.0 });
        }
        let reply = Ok(CommandReply::ChildRunAwaited {
            await_id: run_id.0.clone(),
        });
        let children = self.children();
        if children.waiting.iter().any(|(id, _)| *id == run_id)
            || children.reads.values().any(|id| *id == run_id)
        {
            return reply;
        }
        if children.conflicted {
            // Without the hook every child's value is read at once.
            if self.read_child(run_id)?.is_none() {
                return self.stopped_reply();
            }
            return reply;
        }
        children.waiting.push((run_id.clone(), true));
        children.to_check.push(run_id);
        if children.parked {
            // A parked loop takes the new child once the workflow waits, so
            // children awaited together are read together.
            children.nudged = true;
        } else if !children.running {
            children.running = true;
            self.children_start()?;
            self.children_progress()?;
        }
        reply
    }

    /// Lets a parked loop take the children awaited since it parked: the
    /// workflow suspended.
    pub(super) fn children_before_wait(&mut self) -> Result<(), String> {
        let children = self.children();
        if !children.nudged {
            return Ok(());
        }
        children.nudged = false;
        children.parked = false;
        self.children_progress()
    }

    /// Applies one of the core's own jobs, then runs the loop as far as it
    /// goes. `payload` is a hook payload's devalue text, and `outcome` a
    /// read's: its output's devalue text, or none when it failed.
    pub(super) fn children_job(&mut self, job: OwnJob) -> Result<(), String> {
        let children = self.children();
        match job {
            OwnJob::HookCreated => children.created = true,
            OwnJob::HookConflict => children.conflict = true,
            OwnJob::HookReceived(payload) => children.payloads.push_back(payload),
            OwnJob::HookClaimed => {
                let released = children.fail();
                return self.read_released(released);
            }
            OwnJob::StepCompleted(output) => {
                children.checked = Some(devalue::strings(&output));
            }
            OwnJob::StepFailed => children.checked = Some(None),
            OwnJob::WaitCompleted => children.safety_fired = true,
        }
        self.children_progress()
    }

    /// Creates the completion hook on the first loop.
    fn children_start(&mut self) -> Result<(), String> {
        if self.children().hook.is_some() {
            return Ok(());
        }
        let token = self.completion_token();
        let command = Command::CreateHook {
            token: Some(token),
            metadata: None,
            webhook: false,
            force: false,
            system: true,
            token_retention_until: None,
            retention_option: None,
        };
        let CommandReply::HookCreated { hook_id, .. } = self.on_command(command)? else {
            let released = self.children().fail();
            return self.read_released(released);
        };
        self.children().hook = Some(hook_id.clone());
        // The children are read once the hook's creation is recorded, so
        // the orchestrator that records it replays again.
        self.on_command(Command::AwaitHookCreation { hook_id })?;
        Ok(())
    }

    /// Runs the loop as far as the applied jobs allow.
    fn children_progress(&mut self) -> Result<(), String> {
        let (clock, taken) = self.pass.as_ref().map_or((Timestamp(0), 0), |pass| {
            (pass.clock, pass.taken.len() - pass.queued.len())
        });
        let children = self.children();
        if children.hook.is_none() {
            return Ok(());
        }
        if children.safety_fired {
            // A safety wait that fires while the loop waits reads every
            // awaited child again. One that fires at another time is
            // dropped.
            children.safety_fired = false;
            children.safety = None;
            if children.running && children.parked {
                children.safety_index += 1;
                children.parked = false;
                let again: Vec<RunId> = children
                    .waiting
                    .iter()
                    .filter(|(_, waiting)| *waiting)
                    .map(|(child, _)| child.clone())
                    .collect();
                children.to_check.extend(again);
            }
        }
        // A payload wakes the parked loop.
        if children.parked && !children.payloads.is_empty() {
            children.parked = false;
        }
        loop {
            let children = self.children();
            if !children.running || children.parked {
                return Ok(());
            }
            if !children.registered {
                // The hook's registration arrives as its creation or conflict
                // job.
                if children.conflict {
                    let released = children.fail();
                    return self.read_released(released);
                }
                if !children.created {
                    return Ok(());
                }
                children.registered = true;
                if children.safety.is_none() {
                    children.safety_index = 0;
                }
                continue;
            }
            if children.check.is_some() {
                let Some(checked) = children.checked.take() else {
                    return Ok(());
                };
                children.check = None;
                let Some(finished) = checked else {
                    // The read failed for good: every waiting child's value
                    // is read, which reports any error of its own.
                    children.to_check.clear();
                    let released = children.release_all();
                    children.stop();
                    return self.read_released(released);
                };
                let released: Vec<RunId> = finished
                    .iter()
                    .filter_map(|child| children.release(child))
                    .collect();
                self.read_released(released)?;
                continue;
            }
            if !children.waiting.iter().any(|(_, waiting)| *waiting) {
                children.stop();
                return Ok(());
            }
            if !children.to_check.is_empty() {
                let to_check = std::mem::take(&mut children.to_check);
                let ids: Vec<&str> = to_check.iter().map(|id| id.0.as_str()).collect();
                let input = devalue::read_finished_runs_input(&ids);
                let command = Command::Step {
                    step_name: READ_FINISHED_RUNS_STEP.to_owned(),
                    input: EncodedValue::from_devalue(input.as_bytes()),
                    inline: InlinePolicy::Auto,
                    input_error: None,
                    replay_only: false,
                };
                match self.on_command(command)? {
                    CommandReply::StepScheduled { correlation_id } => {
                        self.children().check = Some(correlation_id);
                    }
                    _ => {
                        let children = self.children();
                        let released = children.release_all();
                        children.stop();
                        return self.read_released(released);
                    }
                }
                continue;
            }
            children.looked = taken;
            if let Some(payload) = children.payloads.pop_front() {
                match devalue::string_key(&payload, "runId") {
                    Some(child) => {
                        let released: Vec<RunId> = children.release(&child).into_iter().collect();
                        self.read_released(released)?;
                    }
                    None => {
                        let released = children.fail();
                        return self.read_released(released);
                    }
                }
                continue;
            }
            if children.safety.is_none() {
                let until = Timestamp(clock.0 + safety_check_delay(children.safety_index));
                if let CommandReply::WaitScheduled { correlation_id } =
                    self.on_command(Command::Sleep { until })?
                {
                    self.children().safety = Some(correlation_id);
                }
            }
            self.children().parked = true;
        }
    }

    /// Reads the values of the released children, in order.
    fn read_released(&mut self, released: Vec<RunId>) -> Result<(), String> {
        for child in released {
            if self.read_child(child)?.is_none() {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Schedules the read of a released child's value.
    fn read_child(&mut self, child: RunId) -> Result<Option<StepId>, String> {
        let step = self.read_value(&child, true)?;
        if let Some(step) = &step {
            self.children().reads.insert(step.clone(), child);
        }
        Ok(step)
    }

    /// Schedules the step that reads a run's value, a child's with the
    /// workflow as its parent; none when the replay diverged.
    fn read_value(&mut self, run_id: &RunId, child: bool) -> Result<Option<StepId>, String> {
        let parent = child.then(|| self.run().run_id.0.clone());
        let input = devalue::read_return_value_input(&run_id.0, parent.as_deref());
        let command = Command::Step {
            step_name: READ_RETURN_VALUE_STEP.to_owned(),
            input: EncodedValue::from_devalue(input.as_bytes()),
            inline: InlinePolicy::Auto,
            input_error: None,
            replay_only: false,
        };
        Ok(match self.on_command(command)? {
            CommandReply::StepScheduled { correlation_id } => Some(correlation_id),
            _ => None,
        })
    }

    /// The reply to a command once the replay diverged.
    fn stopped_reply(&self) -> Result<CommandReply, String> {
        let reason = self
            .pass
            .as_ref()
            .and_then(|pass| pass.divergence.as_ref())
            .map(|divergence| divergence.message.clone())
            .unwrap_or_default();
        Ok(CommandReply::Diverged { reason })
    }
}

/// One of the core's own jobs of the waits for runs.
pub(super) enum OwnJob {
    HookCreated,
    HookConflict,
    HookReceived(Vec<u8>),
    HookClaimed,
    StepCompleted(Vec<u8>),
    StepFailed,
    WaitCompleted,
}
