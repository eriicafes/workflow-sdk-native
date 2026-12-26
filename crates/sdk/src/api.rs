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
use workflow_sdk_rs_core::protocol::entities::AttributeChange;
use workflow_sdk_rs_core::protocol::ids::{HookId, WaitId};
use workflow_sdk_rs_core::protocol::worker::{Command, CommandReply};

use crate::Error;
use crate::error::timestamp;
use crate::executor::{self, Replay, with_replay};

/// Returns the current time: in workflow code, the replay clock, which
/// reads the time of the last event the replay reached, and otherwise the
/// system time, which follows a paused Tokio clock with the `testing`
/// feature.
pub fn now() -> SystemTime {
    with_replay(|replay| system_time(replay.now.get().0)).unwrap_or_else(crate::clock::system_now)
}

/// Returns a random float in [0, 1): in workflow code, drawn from the run's
/// seed as the Workflow SDK's `Math.random` draws it.
pub fn random() -> f64 {
    random_values(1).pop().unwrap_or_default()
}

/// Returns random bytes: in workflow code, drawn from the run's seed as the
/// Workflow SDK's `crypto.getRandomValues` draws them.
pub fn random_bytes(len: usize) -> Vec<u8> {
    let drawn =
        with_replay(
            |replay| match replay.command(Command::RandomBytes { count: len as u32 }) {
                Some(CommandReply::Bytes { bytes }) => bytes.as_bytes().to_vec(),
                _ => vec![0; len],
            },
        );
    drawn.unwrap_or_else(|| {
        let mut bytes = vec![0; len];
        getrandom::fill(&mut bytes).expect("the system has no randomness");
        bytes
    })
}

/// Returns a random version 4 UUID: in workflow code, drawn from the run's
/// seed as the Workflow SDK's `crypto.randomUUID` draws it.
pub fn uuid() -> String {
    let drawn = with_replay(|replay| match replay.command(Command::Uuid) {
        Some(CommandReply::Uuid { uuid }) => uuid,
        _ => String::new(),
    });
    drawn.unwrap_or_else(|| {
        let mut values = random_values(31).into_iter();
        workflow_sdk_rs_core::seed::uuid(|| values.next().unwrap_or_default())
    })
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
            Some(CommandReply::WaitScheduled {
                correlation_id: wait_id,
            }) => Some(wait_id),
            _ => None,
        }
    }) else {
        let delay = deadline.duration_since(now()).unwrap_or_default();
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

/// What workflow and step code read about their run, as the Workflow SDK's
/// `getWorkflowMetadata()` returns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowMetadata {
    /// The run's ID.
    pub workflow_run_id: String,
    /// The workflow's name.
    pub workflow_name: String,
    /// The deployment the run is pinned to; empty when the World has none.
    pub deployment_id: String,
    /// When the run started.
    pub workflow_started_at: SystemTime,
    /// The first run of the run's lineage.
    pub root_run_id: String,
    /// The app's base URL, which the World's webhook URLs are made under:
    /// the World's [`base_url`](crate::worlds::World::base_url), as the
    /// core names it in the run's [`RunInfo`](workflow_sdk_rs_core::protocol::worker::RunInfo).
    pub url: String,
    /// The capabilities active for the run.
    pub features: WorkflowFeatures,
}

/// The capabilities active for a run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkflowFeatures {
    /// Whether the run's data is encrypted at rest: its inputs, outputs,
    /// hook payloads and stream chunks.
    pub encryption: bool,
}

/// Returns the run's metadata in workflow and step code, as the Workflow
/// SDK's `getWorkflowMetadata()` does, and `None` elsewhere.
pub fn get_workflow_metadata() -> Option<WorkflowMetadata> {
    if let Some(metadata) = with_replay(|replay| run_metadata(&replay.run)) {
        return Some(metadata);
    }
    let step = crate::step::scope()?;
    Some(run_metadata(&step.invocation.run))
}

fn run_metadata(run: &workflow_sdk_rs_core::protocol::worker::RunInfo) -> WorkflowMetadata {
    WorkflowMetadata {
        workflow_run_id: run.run_id.0.clone(),
        workflow_name: run.workflow_name.clone(),
        deployment_id: run.deployment_id.clone(),
        workflow_started_at: system_time(run.started_at.0),
        root_run_id: run.root_run_id.0.clone(),
        url: run.url.clone(),
        features: WorkflowFeatures {
            encryption: run.encryption,
        },
    }
}

/// Sets run attributes, which the Workflow SDK's tools show and filter runs
/// by. In workflow code the write is durable; in a step it is written for
/// the step's attempt. Keys with the reserved `$` prefix are refused: see
/// [`set_attributes_with`].
///
/// Outside workflow and step code it returns a
/// `NotInWorkflowOrStepContextError`.
pub async fn set_attributes<K, V>(
    attributes: impl IntoIterator<Item = (K, Option<V>)>,
) -> Result<(), Error>
where
    K: Into<String>,
    V: Into<String>,
{
    set_attributes_with(attributes, SetAttributesOptions::new()).await
}

/// Options of [`set_attributes_with`]: [`SetAttributesOptions::new`] sets
/// attributes as [`set_attributes`] does, and each method sets one option.
#[derive(Clone, Copy, Debug, Default)]
pub struct SetAttributesOptions {
    allow_reserved_attributes: bool,
}

impl SetAttributesOptions {
    /// Returns the options of [`set_attributes`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Permits keys with the reserved `$` prefix, which the SDK's own
    /// attributes use, such as `$retention`, as the Workflow SDK's
    /// `allowReservedAttributes` does.
    pub fn allow_reserved_attributes(mut self) -> Self {
        self.allow_reserved_attributes = true;
        self
    }
}

/// Sets run attributes with options, as the Workflow SDK's
/// `setAttributes(attributes, options)` does.
///
/// Outside workflow and step code it returns a
/// `NotInWorkflowOrStepContextError`.
pub async fn set_attributes_with<K, V>(
    attributes: impl IntoIterator<Item = (K, Option<V>)>,
    options: SetAttributesOptions,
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
        allow_reserved_attributes: options.allow_reserved_attributes,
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

/// The options of a hook, as the Workflow SDK's `createHook` takes them.
/// [`HookOptions::new`] creates a hook as [`create_hook`] does; each method
/// sets one option.
#[derive(Clone, Debug, Default)]
pub struct HookOptions {
    token: Option<String>,
    force: bool,
    is_webhook: bool,
    min_retention: Option<Duration>,
    /// The metadata as devalue text, or why it did not encode.
    metadata: Option<Result<String, String>>,
}

impl HookOptions {
    /// Returns the options of a hook with a token drawn from the run's seed.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the token to claim, instead of one drawn from the run's seed.
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Takes the token from the run that holds it, as the Workflow SDK's
    /// `experimental_force` does. It needs an explicit token and a World
    /// that supports it.
    pub fn force(mut self) -> Self {
        self.force = true;
        self
    }

    /// Sets whether the hook resumes through HTTP requests to its URL, as
    /// the Workflow SDK's `isWebhook` does: its payloads are the requests.
    /// [`create_webhook`](crate::create_webhook) sets it, with the
    /// webhook's URL and responses.
    pub fn is_webhook(mut self, is_webhook: bool) -> Self {
        self.is_webhook = is_webhook;
        self
    }

    /// Keeps the token unavailable for at least `retention` from the hook's
    /// creation, by the replay clock, even after the run ends, as the
    /// Workflow SDK's `minRetention` does. [`Hook::dispose`] releases it at
    /// once. It needs a World that keeps hook tokens, and is not available
    /// on webhooks.
    pub fn min_retention(mut self, retention: Duration) -> Self {
        self.min_retention = Some(retention);
        self
    }

    /// Stores `metadata` with the hook, which a caller that looks the hook
    /// up by its token reads, as the Workflow SDK's `metadata` option does.
    /// A value that does not encode creates no hook: the hook's
    /// [`next`](Hook::next) returns the error.
    pub fn metadata<T: Serialize + ?Sized>(mut self, metadata: &T) -> Self {
        self.metadata = Some(encode_payload(metadata).map_err(|error| error.to_string()));
        self
    }

    /// Sets the metadata as devalue text.
    pub(crate) fn with_metadata_text(mut self, metadata: String) -> Self {
        self.metadata = Some(Ok(metadata));
        self
    }
}

/// Creates a hook with a token drawn from the run's seed. Payloads sent to
/// its token with [`Client::resume_hook`](crate::Client::resume_hook)
/// resume the workflow.
///
/// Outside workflow code the hook's [`next`](Hook::next) returns a
/// `NotInWorkflowContextError`.
pub fn create_hook<T: DeserializeOwned>() -> Hook<T> {
    create_hook_with(HookOptions::default())
}

/// Creates a hook with options.
///
/// Outside workflow code the hook's [`next`](Hook::next) returns a
/// `NotInWorkflowContextError`.
pub fn create_hook_with<T: DeserializeOwned>(options: HookOptions) -> Hook<T> {
    let created = with_replay(|replay| {
        if let Some(lost) = replay.lease_lost() {
            return Err(lost);
        }
        let metadata = options
            .metadata
            .transpose()
            .map_err(|error| Error::named("SerializationError", error))?;
        let token_retention_until = options
            .min_retention
            .map(|retention| timestamp(system_time(replay.now.get().0) + retention));
        let command = Command::CreateHook {
            token: options.token,
            metadata: metadata.map(executor::encoded),
            webhook: options.is_webhook,
            force: options.force,
            system: false,
            token_retention_until,
            retention_option: None,
        };
        Ok(match replay.command(command) {
            Some(CommandReply::HookCreated { hook_id, token }) => Some((hook_id, token)),
            _ => None,
        })
    })
    .unwrap_or_else(|| {
        Err(Error::wrong_context(
            "workflow::create_hook",
            crate::error::CallContext::Workflow,
        ))
    });
    let (created, failure) = match created {
        Ok(created) => (created, None),
        Err(failure) => (None, Some(failure)),
    };
    let (id, token) = created.unzip();
    Hook {
        id,
        token: token.unwrap_or_default(),
        failure,
        force: options.force,
        _payload: PhantomData,
    }
}

/// A hook: a token that payloads are sent to, and the stream of payloads
/// it receives.
pub struct Hook<T> {
    /// `None` when the replay stopped as the hook was created.
    id: Option<HookId>,
    token: String,
    /// Why the hook was not created: the `LockLostError` it was created
    /// under, its metadata's encoding error, or its creation outside
    /// workflow code.
    failure: Option<Error>,
    /// Whether the hook asked for a forced claim.
    force: bool,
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
    ///
    /// A hook is also a [`Stream`](futures_util::Stream) of its payloads,
    /// which never ends on its own, for the stream combinators, such as
    /// `hook.take(3).try_collect::<Vec<_>>()`. This method shadows
    /// `StreamExt::next`.
    pub async fn next(&mut self) -> Result<T, Error> {
        std::future::poll_fn(|cx| self.poll_payload(cx)).await
    }

    /// Polls for the hook's next payload.
    fn poll_payload(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, Error>> {
        if let Some(failure) = self.failure.clone() {
            return Poll::Ready(Err(failure));
        }
        if let Some(lost) = with_replay(Replay::lease_lost).flatten() {
            return Poll::Ready(Err(lost));
        }
        let Some(id) = self.id.clone() else {
            // The replay stopped as the hook was created, and never resumes.
            let _ = Pin::new(&mut executor::Halted).poll(cx);
            return Poll::Pending;
        };
        let polled = with_replay(|replay| {
            replay.poll_hook(&id, cx, |hook| {
                if let Some(payload) = hook.payloads.pop_front() {
                    Some(Ok(executor::text(&payload)))
                } else if let Some(run) = &hook.conflict {
                    Some(Err(match &hook.force_unsupported {
                        Some(message) if self.force => {
                            Error::named("FatalError", message.clone()).into_fatal()
                        }
                        _ => Error::hook_conflict(&self.token, Some(&run.0), false),
                    }))
                } else if let Some(claim) = &hook.claimed {
                    Some(Err(Error::hook_force_claimed(
                        &self.token,
                        &claim.run_id.0,
                        Some(&claim.hook_id.0),
                    )))
                } else {
                    None
                }
            })
        });
        match polled.flatten() {
            Some(received) => {
                Poll::Ready(received.and_then(|received| Ok(crate::devalue::from_str(&received)?)))
            }
            None => Poll::Pending,
        }
    }

    /// Waits for the hook's creation and reports the run that holds its
    /// token when another does, as the SDK's `hook.getConflict()`: `None`
    /// once the hook is created, or once another run took its token over.
    /// A forced hook whose World answered with a conflict because it cannot
    /// force-claim tokens fails with the SDK's `FatalError`.
    pub async fn get_conflict(&self) -> Result<Option<String>, Error> {
        let Some(id) = self.id.clone() else {
            return Ok(None);
        };
        with_replay(|replay| {
            replay.command(Command::AwaitHookCreation {
                hook_id: id.clone(),
            })
        });
        std::future::poll_fn(|cx| {
            let polled = with_replay(|replay| {
                replay.poll_hook(&id, cx, |hook| match &hook.conflict {
                    Some(_) if self.force && hook.force_unsupported.is_some() => {
                        let message = hook.force_unsupported.clone().unwrap_or_default();
                        Some(Err(Error::named("FatalError", message).into_fatal()))
                    }
                    Some(run) => Some(Ok(Some(run.0.clone()))),
                    None if hook.created || hook.claimed.is_some() => Some(Ok(None)),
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

impl<T: DeserializeOwned> futures_util::Stream for Hook<T> {
    type Item = Result<T, Error>;

    /// Polls for the hook's next payload; the stream never ends on its own.
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_payload(cx).map(Some)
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
