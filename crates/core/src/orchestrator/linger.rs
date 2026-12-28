//! Lingering: an orchestrator delivery with nothing left to run stays in
//! the delivery while its run waits on work done elsewhere, or on a wait
//! due soon, as the Workflow SDK's `lingerForExternalWork` does.
//!
//! A pass that ends with nothing to run lingers when the World pushes its
//! run's events (`events.subscribe`): for [`Limits::orchestrator_linger`]
//! while the run waits on a background step, for
//! [`Limits::orchestrator_hook_linger`] while it waits on open hooks alone,
//! and until its next wait is due when that is within
//! [`Limits::orchestrator_wait_linger`], never past the inline cutoff. The
//! session watches the run's log meanwhile: another writer's event, or a
//! wait falling due, starts another pass; the time running out, or the push
//! going down, ends the delivery as it would have ended. A linger for a
//! wait arms the run's timers first, so the wait is covered if the
//! delivery dies.
//!
//! [`Limits::orchestrator_linger`]: crate::protocol::worker::Limits::orchestrator_linger
//! [`Limits::orchestrator_hook_linger`]: crate::protocol::worker::Limits::orchestrator_hook_linger
//! [`Limits::orchestrator_wait_linger`]: crate::protocol::worker::Limits::orchestrator_wait_linger

use crate::hash::{HashMap, HashSet};

use super::{CHILD_RUN_COMPLETION_TOKEN_PREFIX, OrchestratorDelivery, State};
use crate::delivery::Action;
use crate::protocol::event::EventKind;
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{LingerTimes, LogLevel, LogRecord};

/// How long a delivery lingers on a background step when the limits leave
/// it unset, as the SDK's `DEFAULT_ORCHESTRATOR_LINGER_MS`.
pub const ORCHESTRATOR_LINGER_MS: u64 = 5_000;
/// How long it lingers on open hooks when the limits leave it unset, as
/// the SDK's `DEFAULT_ORCHESTRATOR_HOOK_LINGER_MS`.
pub const ORCHESTRATOR_HOOK_LINGER_MS: u64 = 5_000;
/// How long a linger for a wait runs past the wait's deadline, and how far
/// past the wait window a wait may be due and still count, as the SDK's
/// `ORCHESTRATOR_WAIT_LINGER_SLACK_MS`.
const WAIT_LINGER_SLACK_MS: i64 = 1_000;

/// What a run waits on outside its orchestrator.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ExternalWork {
    /// A step that runs from its own message.
    Step,
    /// Open hooks alone.
    Hook,
}

/// What a linger was taken for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum LingerKind {
    Wait,
    Step,
    Hook,
}

/// A linger in progress.
pub(super) struct Linger {
    /// When it ends without news.
    until: Timestamp,
    kind: LingerKind,
    /// When the delivery last started waiting.
    since: Timestamp,
    /// How long it waited so far, once it has.
    waited: Option<u64>,
}

impl OrchestratorDelivery {
    /// Lingers instead of ending a pass that has nothing left to run, when
    /// the run waits on work done elsewhere or a wait due soon. `None` when
    /// it doesn't linger.
    pub(super) fn linger(&mut self, now: Timestamp) -> Option<Action> {
        if !self
            .start
            .host
            .methods
            .iter()
            .any(|m| m == "events.subscribe")
            || self.end_seen()
        {
            return None;
        }
        let work = self.external_work();
        let (until, for_wait) = self.linger_until(work, now)?;
        let kind = match (for_wait, work) {
            (true, _) | (_, None) => LingerKind::Wait,
            (false, Some(ExternalWork::Step)) => LingerKind::Step,
            (false, Some(ExternalWork::Hook)) => LingerKind::Hook,
        };
        let linger = Linger {
            until,
            kind,
            since: now,
            waited: None,
        };
        if for_wait {
            let timers = self.arm_timers(now);
            if !timers.is_empty() {
                self.state = State::ArmBeforeLinger(linger);
                return Some(Action::Effects(timers));
            }
        }
        Some(self.keep_lingering(now, linger))
    }

    /// Waits on in the linger, until it ends or the run's next wait falls
    /// due. Waiting is not replay work.
    pub(super) fn keep_lingering(&mut self, now: Timestamp, mut linger: Linger) -> Action {
        self.pause_budget(now);
        linger.since = now;
        let wake = match self.next_due(now) {
            Some(due) if due.0 < linger.until.0 => due,
            _ => linger.until,
        };
        self.state = State::Lingering(linger);
        Action::Linger(wake)
    }

    /// Goes on after a linger's wait: another pass when the feed brought
    /// another writer's event or a wait fell due, more lingering until its
    /// end, and otherwise the delivery's end.
    pub(super) fn lingered(
        &mut self,
        now: Timestamp,
        mut linger: Linger,
        log_grew: bool,
    ) -> Action {
        self.resume_budget(now);
        self.add_linger_time(&mut linger, now);
        if log_grew {
            self.log_lingered("Lingering delivery resumed", &linger);
            return self.read_after();
        }
        if self
            .due_waits(now)
            .iter()
            .any(|wait| wait.kind != super::timers::WaitKind::Rate)
        {
            self.log_lingered("Lingering delivery resumed", &linger);
            return self.begin_pass(now);
        }
        if now.0 < linger.until.0 {
            return self.keep_lingering(now, linger);
        }
        self.log_lingered("Lingering delivery found no new work", &linger);
        self.end_pass(now)
    }

    fn log_lingered(&mut self, message: &str, linger: &Linger) {
        let kind = match linger.kind {
            LingerKind::Wait => "wait",
            LingerKind::Step => "step",
            LingerKind::Hook => "hook",
        };
        let record = LogRecord::new(LogLevel::Debug, message)
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("kind", kind)
            .with("lingeredMs", linger.waited.unwrap_or_default());
        self.log(record);
    }

    /// Ends a linger whose feed went down: the delivery ends as it would
    /// have without lingering.
    pub(crate) fn feed_down(&mut self, now: Timestamp) -> Action {
        match std::mem::replace(&mut self.state, State::ReadRun) {
            State::Lingering(mut linger) => {
                self.resume_budget(now);
                // A feed that is down before the delivery waited at all was
                // never up.
                if linger.waited.is_none() && now == linger.since {
                    let record =
                        LogRecord::new(LogLevel::Debug, "Not lingering: live event feed is down")
                            .with("workflowRunId", self.message.run_id.0.clone());
                    self.log(record);
                    return self.end_pass(now);
                }
                self.add_linger_time(&mut linger, now);
                let message = "Lingering delivery ended: live event feed went down";
                self.log_lingered(message, &linger);
                self.end_pass(now)
            }
            _ => unreachable!("only a lingering orchestrator hears its feed went down"),
        }
    }

    /// The time the delivery lingered, by kind, for the host's span.
    pub(crate) fn linger_times(&self) -> Option<LingerTimes> {
        self.linger_times
    }

    fn add_linger_time(&mut self, linger: &mut Linger, now: Timestamp) {
        let ms = (now.0 - linger.since.0).max(0) as u64;
        linger.waited = Some(linger.waited.unwrap_or_default() + ms);
        let times = self.linger_times.get_or_insert_with(LingerTimes::default);
        match linger.kind {
            LingerKind::Wait => times.wait += ms,
            LingerKind::Step => times.step += ms,
            LingerKind::Hook => times.hook += ms,
        }
    }

    /// When a delivery with nothing left to run stops lingering, and
    /// whether that is for a wait, as the SDK's `orchestratorLingerUntil`:
    /// the later of the window for what the run waits on and, when its
    /// next wait is due within the wait window and by the inline cutoff,
    /// just past that wait. Never past the inline cutoff.
    fn linger_until(
        &self,
        work: Option<ExternalWork>,
        now: Timestamp,
    ) -> Option<(Timestamp, bool)> {
        let limits = &self.start.limits;
        let linger = limits
            .orchestrator_linger
            .map_or(ORCHESTRATOR_LINGER_MS, |ms| ms.0);
        let hook = limits
            .orchestrator_hook_linger
            .map_or(ORCHESTRATOR_HOOK_LINGER_MS, |ms| ms.0)
            .min(linger);
        let wait_window = limits
            .orchestrator_wait_linger
            .map_or(linger, |ms| ms.0)
            .min(linger);
        let external = match work {
            Some(ExternalWork::Step) => linger,
            Some(ExternalWork::Hook) => hook,
            None => 0,
        };
        let cap = self.inline_cutoff();
        let mut until = now.0 + external.min(i64::MAX as u64) as i64;
        let mut for_wait = false;
        if let Some(next) = self.next_due(now)
            && wait_window > 0
            && next.0 <= cap
            && next.0 - WAIT_LINGER_SLACK_MS - now.0 <= wait_window.min(i64::MAX as u64) as i64
        {
            let wait_until = next.0 + WAIT_LINGER_SLACK_MS;
            if wait_until > until {
                until = wait_until;
                for_wait = true;
            }
        }
        let until = until.min(cap);
        (until > now.0).then_some((Timestamp(until), for_wait))
    }

    /// What the run waits on outside its orchestrator, as the SDK's
    /// `externalWorkOf`: a step that runs from its own message (one that
    /// isn't inline, or was retried), else an open hook. The child-run
    /// completion hook counts only while the workflow awaits a child.
    fn external_work(&self) -> Option<ExternalWork> {
        let awaits_child = |id: &str| {
            self.pass.as_ref().is_some_and(|pass| {
                pass.children.awaits_child()
                    || pass.observed.as_ref().is_some_and(|ids| ids.contains(id))
            })
        };
        let holds_hook = self.pass.as_ref().is_some_and(|pass| pass.holds_hook);
        let mut steps: HashMap<&str, (bool, bool)> = HashMap::default();
        let mut retried: HashSet<&str> = HashSet::default();
        let mut hooks: Vec<&str> = Vec::new();
        for event in &self.log.events {
            let id = event.correlation_id.as_str();
            if id.is_empty() {
                continue;
            }
            match &event.kind {
                EventKind::StepCreated(_) => {
                    steps.entry(id).or_insert((false, false));
                }
                EventKind::StepStarted(data) => {
                    if data.creates_step() {
                        steps.entry(id).or_insert((true, false));
                    }
                }
                EventKind::StepRetrying(_) => {
                    if steps.get(id).is_some_and(|(_, terminal)| !terminal) {
                        retried.insert(id);
                    }
                }
                EventKind::StepCompleted(_) | EventKind::StepFailed(_) => {
                    if let Some((_, terminal)) = steps.get_mut(id) {
                        *terminal = true;
                    }
                }
                EventKind::HookCreated(data) => {
                    let idle = data.token.starts_with(CHILD_RUN_COMPLETION_TOKEN_PREFIX)
                        && !awaits_child(id);
                    if !idle {
                        hooks.push(id);
                    }
                }
                EventKind::HookDisposed(_) => hooks.retain(|hook| *hook != id),
                _ => {}
            }
        }
        let background = steps
            .iter()
            .any(|(id, (inline, terminal))| !terminal && (!inline || retried.contains(id)));
        if background {
            Some(ExternalWork::Step)
        } else if !hooks.is_empty() || holds_hook {
            Some(ExternalWork::Hook)
        } else {
            None
        }
    }
}
