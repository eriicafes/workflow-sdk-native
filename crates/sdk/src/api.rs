//! What workflow code calls: time, randomness, sleeps, hooks and
//! attributes.
//!
//! In workflow code each call is durable and replays the same: the time is
//! the replay clock, randomness comes from the run's seed, and a sleep is a
//! timer the World keeps. Outside workflow code, `now`, `random` and
//! `sleep` read the system clock, the system's randomness and a tokio
//! timer, so the same helpers work in steps and plain code.

use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_native_core::protocol::entities::AttributeChange;
use workflow_native_core::protocol::ids::{HookId, RunId, WaitId};
use workflow_native_core::protocol::worker::{Command, CommandReply};

use crate::Error;
use crate::error::timestamp;
use crate::executor::{self, Replay, with_replay};

/// Returns the current time: in workflow code, the replay clock, which
/// reads the time of the last event the replay reached.
pub fn now() -> SystemTime {
    with_replay(|replay| system_time(replay.now.get().0)).unwrap_or_else(SystemTime::now)
}

/// Returns a random float in [0, 1): in workflow code, drawn from the run's
/// seed as the Workflow SDK's `Math.random` draws it.
pub fn random() -> f64 {
    random_values(1).pop().unwrap_or_default()
}

/// Returns random bytes: in workflow code, drawn from the run's seed as the
/// Workflow SDK's `crypto.getRandomValues` draws them.
pub fn random_bytes(len: usize) -> Vec<u8> {
    if executor::in_workflow() {
        return random_values(len)
            .into_iter()
            .map(|value| (value * 256.0).floor() as u8)
            .collect();
    }
    let mut bytes = vec![0; len];
    getrandom::fill(&mut bytes).expect("the system has no randomness");
    bytes
}

/// Returns a random version 4 UUID: in workflow code, drawn from the run's
/// seed as the Workflow SDK's `crypto.randomUUID` draws it.
pub fn uuid() -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut values = random_values(31).into_iter();
    let mut out = String::with_capacity(36);
    for position in 0..36 {
        match position {
            8 | 13 | 18 | 23 => out.push('-'),
            14 => out.push('4'),
            19 => {
                let value = values.next().unwrap_or_default();
                out.push(HEX[8 + (value * 4.0).floor() as usize] as char);
            }
            _ => {
                let value = values.next().unwrap_or_default();
                out.push(HEX[(value * 16.0).floor() as usize] as char);
            }
        }
    }
    out
}

/// Waits for a duration: in workflow code, a durable timer, which survives
/// restarts and costs nothing while it waits.
pub fn sleep(duration: Duration) -> Sleep {
    sleep_until(now() + duration)
}

/// Waits until a time: in workflow code, a durable timer.
pub fn sleep_until(deadline: SystemTime) -> Sleep {
    let Some(wait) = with_replay(|replay| {
        // A lost lease fails the run where the sleep is called, as the
        // SDK's `sleep()` throws its `LockLostError`.
        if let Some(lost) = replay.lease_lost() {
            replay.fail(lost.to_devalue());
            return None;
        }
        let until = timestamp(deadline);
        match replay.command(Command::Sleep { until }) {
            Some(CommandReply::WaitScheduled { wait_id }) => Some(wait_id),
            _ => None,
        }
    }) else {
        let delay = deadline
            .duration_since(SystemTime::now())
            .unwrap_or_default();
        return Sleep(SleepKind::Timer(Box::pin(tokio::time::sleep(delay))));
    };
    match wait {
        Some(wait) => Sleep(SleepKind::Durable(wait)),
        None => Sleep(SleepKind::Halted),
    }
}

/// The future of [`sleep`].
pub struct Sleep(SleepKind);

enum SleepKind {
    Durable(WaitId),
    Timer(Pin<Box<tokio::time::Sleep>>),
    Halted,
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match &mut self.0 {
            SleepKind::Durable(wait) => match with_replay(|replay| replay.wait_fired(wait, cx)) {
                Some(true) => Poll::Ready(()),
                _ => Poll::Pending,
            },
            SleepKind::Timer(timer) => timer.as_mut().poll(cx),
            SleepKind::Halted => Poll::Pending,
        }
    }
}

/// What workflow code reads about its run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowMetadata {
    /// The run's ID.
    pub run_id: String,
    /// The workflow's name.
    pub workflow_name: String,
    /// The deployment the run is pinned to; empty when the World has none.
    pub deployment_id: String,
    /// When the run started.
    pub started_at: SystemTime,
    /// The first run of the run's lineage.
    pub root_run_id: String,
}

/// Returns the run's metadata in workflow code, and `None` outside it.
pub fn metadata() -> Option<WorkflowMetadata> {
    with_replay(|replay| WorkflowMetadata {
        run_id: replay.run.run_id.0.clone(),
        workflow_name: replay.run.workflow_name.clone(),
        deployment_id: replay.run.deployment_id.clone(),
        started_at: system_time(replay.run.started_at.0),
        root_run_id: replay.run.root_run_id.0.clone(),
    })
}

/// Sets run attributes, which the Workflow SDK's tools show and filter runs
/// by. In workflow code the write is durable; in a step it is written for
/// the step's attempt.
///
/// # Panics
///
/// Outside workflow and step code.
pub async fn set_attributes<K, V>(
    attributes: impl IntoIterator<Item = (K, Option<V>)>,
) -> Result<(), Error>
where
    K: Into<String>,
    V: Into<String>,
{
    let changes: Vec<AttributeChange> = attributes
        .into_iter()
        .map(|(key, value)| AttributeChange {
            key: key.into(),
            value: value.map(Into::into),
        })
        .collect();
    if changes.is_empty() {
        return Ok(());
    }
    let command = Command::SetAttributes {
        changes,
        allow_reserved_attributes: false,
    };
    if executor::in_workflow() {
        let id = with_replay(|replay| match replay.command(command) {
            Some(CommandReply::AttributesScheduled { attributes_id }) => Some(attributes_id),
            _ => None,
        })
        .flatten();
        let Some(id) = id else {
            halt().await;
            unreachable!("a halted replay never resumes");
        };
        std::future::poll_fn(
            |cx| match with_replay(|replay| replay.attributes_set(&id, cx)) {
                Some(true) => Poll::Ready(()),
                _ => Poll::Pending,
            },
        )
        .await;
        return Ok(());
    }
    crate::step::set_attributes(command).await
}

/// Options of a hook.
#[derive(Clone, Debug, Default)]
pub struct HookOptions {
    /// The token to claim; one drawn from the run's seed when unset.
    pub token: Option<String>,
    /// Takes the token from the run that holds it.
    pub force: bool,
    /// Resumes through HTTP requests to the hook's URL.
    pub webhook: bool,
}

/// Creates a hook with a token drawn from the run's seed. Payloads sent to
/// its token with [`Client::resume_hook`](crate::Client::resume_hook)
/// resume the workflow.
///
/// # Panics
///
/// Outside workflow code.
pub fn create_hook<T: DeserializeOwned>() -> Hook<T> {
    create_hook_with(HookOptions::default())
}

/// Creates a hook with options.
///
/// # Panics
///
/// Outside workflow code.
pub fn create_hook_with<T: DeserializeOwned>(options: HookOptions) -> Hook<T> {
    let created = with_replay(|replay| {
        if let Some(lost) = replay.lease_lost() {
            return Err(lost);
        }
        let command = Command::CreateHook {
            token: options.token,
            metadata: None,
            webhook: options.webhook,
            force: options.force,
            system: false,
            token_retention_until: None,
        };
        Ok(match replay.command(command) {
            Some(CommandReply::HookCreated { hook_id, token }) => Some((hook_id, token)),
            _ => None,
        })
    })
    .expect("workflow::create_hook is called outside workflow code");
    let (created, lost) = match created {
        Ok(created) => (created, None),
        Err(lost) => (None, Some(lost)),
    };
    let (id, token) = created.unzip();
    Hook {
        id,
        token: token.unwrap_or_default(),
        lost,
        _payload: PhantomData,
    }
}

/// A hook: a token that payloads are sent to, and the stream of payloads
/// it receives.
pub struct Hook<T> {
    /// `None` when the replay stopped as the hook was created.
    id: Option<HookId>,
    token: String,
    /// The `LockLostError` the hook was created under.
    lost: Option<Error>,
    _payload: PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned> Hook<T> {
    /// The hook's token.
    pub fn token(&self) -> &str {
        &self.token
    }

    /// Waits for the hook's next payload. A payload that does not decode
    /// as `T`, a token another run holds, and a token another hook took
    /// return an error.
    pub async fn next(&mut self) -> Result<T, Error> {
        if let Some(lost) = self.lost.clone() {
            return Err(lost);
        }
        if let Some(lost) = with_replay(Replay::lease_lost).flatten() {
            return Err(lost);
        }
        let Some(id) = self.id.clone() else {
            halt().await;
            unreachable!("a halted replay never resumes");
        };
        let received = std::future::poll_fn(|cx| {
            let polled = with_replay(|replay| {
                replay.poll_hook(&id, cx, |hook| {
                    if let Some(payload) = hook.payloads.pop_front() {
                        Some(Ok(executor::text(&payload)))
                    } else if let Some(run) = &hook.conflict {
                        Some(Err(conflict_error(&self.token, run)))
                    } else if hook.claimed {
                        Some(Err(Error::new(format!(
                            "hook {} lost its token to another hook",
                            id.0
                        ))))
                    } else {
                        None
                    }
                })
            });
            match polled.flatten() {
                Some(received) => Poll::Ready(received),
                None => Poll::Pending,
            }
        })
        .await?;
        Ok(crate::devalue::from_str(&received)?)
    }

    /// Waits for the hook's creation and reports the run that holds its
    /// token when another does, as the SDK's `hook.getConflict()`.
    pub async fn conflict(&self) -> Option<String> {
        let id = self.id.clone()?;
        with_replay(|replay| {
            replay.command(Command::AwaitHookCreation {
                hook_id: id.clone(),
            })
        });
        std::future::poll_fn(|cx| {
            let polled = with_replay(|replay| {
                replay.poll_hook(&id, cx, |hook| match &hook.conflict {
                    Some(run) => Some(Some(run.0.clone())),
                    None if hook.created => Some(None),
                    None => None,
                })
            });
            match polled.flatten() {
                Some(conflict) => Poll::Ready(conflict),
                None => Poll::Pending,
            }
        })
        .await
    }

    /// Releases the hook's token; it receives nothing more.
    pub fn dispose(self) {
        if let Some(id) = self.id {
            with_replay(|replay| replay.command(Command::DisposeHook { hook_id: id }));
        }
    }
}

impl<T: DeserializeOwned + 'static> IntoFuture for Hook<T> {
    type Output = Result<T, Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Result<T, Error>>>>;

    /// Waits for the hook's first payload.
    fn into_future(mut self) -> Self::IntoFuture {
        Box::pin(async move { self.next().await })
    }
}

/// Serializes a hook payload for [`Client::resume_hook`](crate::Client::resume_hook).
pub(crate) fn encode_payload<T: Serialize + ?Sized>(payload: &T) -> Result<String, Error> {
    Ok(crate::devalue::to_string(payload)?)
}

/// Waits forever: workflow code stops where the replay stopped or failed.
pub(crate) async fn halt() {
    let _ = executor::Halted.await;
}

fn conflict_error(token: &str, run: &RunId) -> Error {
    Error::named(
        "HookConflictError",
        format!("Hook token \"{token}\" is already in use by run {run}"),
    )
}

fn random_values(count: usize) -> Vec<f64> {
    let drawn = with_replay(|replay| {
        match replay.command(Command::Random {
            count: count as u32,
        }) {
            Some(CommandReply::Random { values }) => values,
            _ => vec![0.0; count],
        }
    });
    drawn.unwrap_or_else(|| {
        let mut bytes = vec![0u8; count * 8];
        getrandom::fill(&mut bytes).expect("the system has no randomness");
        bytes
            .chunks(8)
            .map(|chunk| {
                let bits = u64::from_le_bytes(chunk.try_into().unwrap_or_default()) >> 11;
                bits as f64 / (1u64 << 53) as f64
            })
            .collect()
    })
}

pub(crate) fn system_time(millis: i64) -> SystemTime {
    if millis >= 0 {
        SystemTime::UNIX_EPOCH + Duration::from_millis(millis as u64)
    } else {
        SystemTime::UNIX_EPOCH - Duration::from_millis(millis.unsigned_abs())
    }
}
