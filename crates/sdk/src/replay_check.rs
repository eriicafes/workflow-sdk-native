//! The replay check `worlds::testing` runs: once a run's workflow
//! completes, the workflow's thread runs it once more from its start, fed
//! the jobs the run's log gave it and answered with the replies its
//! commands got, and fails the run when the second run sends another
//! command or returns another value, as a determinism check replays a
//! finished run's history.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use workflow_sdk_rs_core::delivery::ProtocolError;
use workflow_sdk_rs_core::protocol::payload::EncodedValue;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::worker::{Command, CommandReply, Job, ReplayResult};
use workflow_sdk_rs_core::session::Session as Delivery;

use crate::Error;
use crate::executor::{Live, Replay};
use crate::registry::WorkflowEntry;
use crate::worlds::World;

tokio::task_local! {
    /// Set while a delivery of a World that checks replays runs.
    static CHECK_REPLAYS: bool;
}

/// Runs `delivery` with the workflows it starts checked once they complete.
#[cfg_attr(not(feature = "testing"), allow(dead_code))]
pub(crate) async fn checked<F: Future>(delivery: F) -> F::Output {
    CHECK_REPLAYS.scope(true, delivery).await
}

/// Reports whether the delivery running on this task checks replays.
pub(crate) fn enabled() -> bool {
    CHECK_REPLAYS.try_with(|check| *check).unwrap_or(false)
}

/// A command workflow code sent and the reply it got.
type Sent = (Command, Result<CommandReply, ProtocolError>);

/// What a replay does with the commands of workflow code.
pub(crate) enum Script {
    /// Sends them to the core.
    Off,
    /// Sends them to the core and records them, with the jobs applied.
    Record(RefCell<Record>),
    /// Answers them with the replies a recorded run got.
    Play(Play),
}

/// A run's workflow as it ran from its start: where it started, the jobs
/// applied and the commands sent, in order.
#[derive(Default)]
pub(crate) struct Record {
    start: Option<(Timestamp, String)>,
    jobs: Vec<Job>,
    sent: Vec<Sent>,
}

/// The replies of a recorded run, and how far a second run reached.
pub(crate) struct Play {
    sent: Vec<Sent>,
    next: Cell<usize>,
    diverged: RefCell<Option<String>>,
}

impl Script {
    /// The script of a replay that starts a workflow.
    pub(crate) fn new(check: bool) -> Self {
        if check {
            Script::Record(RefCell::default())
        } else {
            Script::Off
        }
    }

    /// Records where the workflow started.
    pub(crate) fn started(&self, at: Timestamp, input: &str) {
        if let Script::Record(record) = self {
            record.borrow_mut().start = Some((at, input.to_owned()));
        }
    }

    /// Records a job applied.
    pub(crate) fn applied(&self, job: &Job) {
        if let Script::Record(record) = self {
            record.borrow_mut().jobs.push(job.clone());
        }
    }

    /// Answers a command: from the recorded run when playing one, and from
    /// `send`, the core, otherwise.
    pub(crate) fn command(
        &self,
        command: Command,
        send: impl FnOnce(Command) -> Result<CommandReply, ProtocolError>,
    ) -> Result<CommandReply, ProtocolError> {
        match self {
            Script::Off => send(command),
            Script::Record(record) => {
                let reply = send(command.clone());
                record.borrow_mut().sent.push((command, reply.clone()));
                reply
            }
            Script::Play(play) => play.answer(command),
        }
    }
}

impl Play {
    fn answer(&self, command: Command) -> Result<CommandReply, ProtocolError> {
        let index = self.next.get();
        let reason = match self.sent.get(index) {
            Some((sent, reply)) if *sent == command => {
                self.next.set(index + 1);
                return reply.clone();
            }
            Some((sent, _)) => format!(
                "its command {} was {}, and is {} when replayed",
                index + 1,
                describe(sent),
                describe(&command)
            ),
            None => format!(
                "it sent {} commands, and sends {} more when replayed",
                self.sent.len(),
                describe(&command)
            ),
        };
        self.diverged.borrow_mut().get_or_insert(reason.clone());
        Ok(CommandReply::Diverged { reason })
    }
}

/// Runs a completed workflow once more from its start, as its record
/// describes it, and returns the error its run fails with when the second
/// run differs.
pub(crate) fn check(
    replay: &Replay,
    entry: &'static WorkflowEntry,
    world: &Arc<dyn World>,
    delivery: &Arc<Mutex<Delivery>>,
    result: &ReplayResult,
) -> Option<Error> {
    let Script::Record(record) = &replay.script else {
        return None;
    };
    let ReplayResult::Completed { output } = result else {
        return None;
    };
    let record = std::mem::take(&mut *record.borrow_mut());
    let (at, input) = record.start?;
    let play = Play {
        sent: record.sent,
        next: Cell::new(0),
        diverged: RefCell::default(),
    };
    let second = Rc::new(Replay::new(
        world.clone(),
        delivery.clone(),
        replay.run.clone(),
        Script::Play(play),
    ));
    second.now.set(at);
    let mut live = Live::start(second.clone(), entry, input);
    let replayed = live.run(record.jobs.into_iter());
    drop(live);
    let Script::Play(play) = &second.script else {
        unreachable!("the second run plays the record");
    };
    let reason = if let Some(reason) = play.diverged.borrow_mut().take() {
        reason
    } else if play.next.get() < play.sent.len() {
        format!(
            "it sent {} commands, and {} when replayed",
            play.sent.len(),
            play.next.get()
        )
    } else {
        match replayed {
            ReplayResult::Completed { output: again } if again == *output => return None,
            ReplayResult::Completed { output: again } => format!(
                "it returned {}, and {} when replayed",
                value(output),
                value(&again)
            ),
            other => format!("it completed, and {} when replayed", ended(&other)),
        }
    };
    Some(Error::new(format!(
        "the workflow is not deterministic: replayed from its log, {reason}. Workflow code must reach the same steps, sleeps and hooks with the same arguments on every replay: read the time with workflow::now, randomness with workflow::random, and never iterate a HashMap's order into its decisions"
    )))
}

/// A command as the check describes it, cut short: a step by its name and
/// arguments, anything else by its kind and fields.
fn describe(command: &Command) -> String {
    match command {
        Command::Step {
            step_name, input, ..
        } => short(format!(
            "the step {step_name} of {}",
            crate::executor::text(input)
        )),
        other => short(format!("{other:?}")),
    }
}

fn value(output: &EncodedValue) -> String {
    short(crate::executor::text(output))
}

fn ended(result: &ReplayResult) -> &'static str {
    match result {
        ReplayResult::Completed { .. } => "completed",
        ReplayResult::Failed { .. } => "failed",
        ReplayResult::Suspended => "waited",
        _ => "stopped",
    }
}

fn short(mut text: String) -> String {
    const MAX: usize = 300;
    if text.len() > MAX {
        let mut cut = MAX;
        while !text.is_char_boundary(cut) {
            cut -= 1;
        }
        text.truncate(cut);
        text.push('…');
    }
    text
}
