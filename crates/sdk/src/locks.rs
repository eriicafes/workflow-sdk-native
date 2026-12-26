//! Rate limits and locks: calls the World decides, shared by every run of
//! the project and environment, as the Workflow SDK's
//! `experimental_rateLimit()` and `experimental_lock()`.

use std::task::Poll;
use std::time::{Duration, SystemTime};

use workflow_sdk_rs_core::error::ErrorRecord;
use workflow_sdk_rs_core::protocol::worker::{Command, CommandReply};

use crate::Error;
use crate::api::{halt, system_time};
use crate::executor::{HeldSlot, Replay, with_replay};

/// The longest a rate limit call waits.
const MAX_WAIT: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// One [`rate_limit`] call, as the Workflow SDK's
/// `experimental_rateLimit` takes it: [`RateLimitOptions::new`] with the
/// key and its rate, and a method for each other option.
#[derive(Clone, Debug)]
pub struct RateLimitOptions {
    key: String,
    limit: u64,
    period: Duration,
    max_wait: Option<Duration>,
    burst: Option<u64>,
    allow_reserved_key: bool,
}

impl RateLimitOptions {
    /// Returns the options of a call on `key`, which lets `limit` calls
    /// through per `period`, at most a day. Every call with the same key
    /// shares its rate. A key is from 1 character to 512 bytes; keys that
    /// start with `$` are reserved. Keys are stored as they are in the
    /// run's events, so they should hold no personal data.
    pub fn new(key: impl Into<String>, limit: u64, period: Duration) -> Self {
        RateLimitOptions {
            key: key.into(),
            limit,
            period,
            max_wait: None,
            burst: None,
            allow_reserved_key: false,
        }
    }

    /// Sets the longest the call waits for its slot, at most and by
    /// default 30 days.
    pub fn max_wait(mut self, max_wait: Duration) -> Self {
        self.max_wait = Some(max_wait);
        self
    }

    /// Sets how many calls may go ahead at once on an idle key; one, no
    /// burst, by default.
    pub fn burst(mut self, burst: u64) -> Self {
        self.burst = Some(burst);
        self
    }

    /// Allows a key that starts with `$`, which the Workflow SDK's
    /// libraries own.
    pub fn allow_reserved_key(mut self) -> Self {
        self.allow_reserved_key = true;
        self
    }
}

/// Waits for a slot under a rate limit, in workflow code. Calls on one key
/// get slots at most `limit` per `period`. A call whose slot is now returns
/// at once; otherwise the run sleeps until its slot, like [`sleep`](crate::sleep).
/// When the slot would come after `max_wait`, the call returns a
/// `RateLimitMaxWaitError` without using up a slot.
///
/// Experimental: needs a World that keeps rate limits, and runs created at
/// spec version 10 or later.
///
/// Outside workflow code it returns a `NotInWorkflowContextError`.
pub async fn rate_limit(options: RateLimitOptions) -> Result<(), Error> {
    let key = options.key.clone();
    let scheduled = with_replay(|replay| {
        if let Some(lost) = replay.lease_lost() {
            return Some(Err(lost));
        }
        let max_wait = options.max_wait.unwrap_or(MAX_WAIT).min(MAX_WAIT);
        let command = Command::RateLimit {
            key: options.key,
            limit: options.limit,
            period_ms: options.period.as_millis() as u64,
            expires_at: replay.now.get().add_millis(max_wait.as_millis() as i64),
            burst: options.burst,
            allow_reserved_key: options.allow_reserved_key,
        };
        match replay.try_command(command)? {
            Ok(CommandReply::RateScheduled { rate_id }) => Some(Ok(rate_id)),
            Ok(_) => None,
            Err(message) => Some(Err(Error::named("RangeError", message))),
        }
    })
    .unwrap_or_else(|| {
        Some(Err(Error::wrong_context(
            "workflow::rate_limit",
            crate::error::CallContext::Workflow,
        )))
    });
    let Some(rate_id) = scheduled.transpose()? else {
        halt().await;
        unreachable!("a halted replay never resumes");
    };
    let settled = std::future::poll_fn(|cx| {
        match with_replay(|replay| replay.rate_settled(&rate_id, cx)).flatten() {
            Some(outcome) => Poll::Ready(outcome),
            None => Poll::Pending,
        }
    })
    .await;
    settled.map_err(|acquire_at| sdk_error(ErrorRecord::rate_limit_max_wait(&key, acquire_at)))
}

/// One [`lock`] call, as the Workflow SDK's `experimental_lock` takes it:
/// [`LockOptions::new`] makes a mutex with an hour's lease, and a method
/// sets each option.
#[derive(Clone, Debug)]
pub struct LockOptions {
    concurrency: u64,
    lease: Duration,
    allow_reserved_key: bool,
}

impl LockOptions {
    /// Returns the options of a mutex, one slot per key, with an hour's
    /// lease.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets how many calls on the key may hold a slot at once; one, a
    /// mutex, by default.
    pub fn concurrency(mut self, concurrency: u64) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// Sets how long the slot is held at most, from a minute to a day; an
    /// hour by default. A slot whose lease runs out frees itself for the
    /// next call.
    pub fn lease(mut self, lease: Duration) -> Self {
        self.lease = lease;
        self
    }

    /// Allows a key that starts with `$`, which the Workflow SDK's
    /// libraries own.
    pub fn allow_reserved_key(mut self) -> Self {
        self.allow_reserved_key = true;
        self
    }
}

impl Default for LockOptions {
    fn default() -> Self {
        LockOptions {
            concurrency: 1,
            lease: Duration::from_secs(60 * 60),
            allow_reserved_key: false,
        }
    }
}

/// Holds one of at most `concurrency` slots on a key, in workflow code.
/// Returns the slot once it is held: a call that can't hold one at once
/// waits its turn, first come first served, and the run suspends like
/// [`sleep`](crate::sleep). Give the slot back with [`LockSlot::release`],
/// which waits for the release to be recorded, or by dropping it, which
/// doesn't; [`with_lock`] holds a slot while a closure runs. A slot the run
/// ends with is freed by the World, and one whose lease runs out frees
/// itself.
///
/// Once the lease of a slot the run holds has run out, the run's next step,
/// sleep, hook, lock or rate limit call fails with a `LockLostError`, while
/// a step already running finishes.
///
/// Experimental: needs a World that keeps locks, and runs created at spec
/// version 11 or later.
///
/// Outside workflow code it returns a `NotInWorkflowContextError`.
pub async fn lock(key: impl Into<String>, options: LockOptions) -> Result<LockSlot, Error> {
    let key = key.into();
    let scheduled = with_replay(|replay| {
        if let Some(lost) = replay.lease_lost() {
            return Some(Err(lost));
        }
        let command = Command::Lock {
            key: key.clone(),
            concurrency: options.concurrency,
            lease_ttl_ms: options.lease.as_millis() as u64,
            allow_reserved_key: options.allow_reserved_key,
        };
        match replay.try_command(command)? {
            Ok(CommandReply::LockScheduled { lock_id }) => Some(Ok(lock_id)),
            Ok(_) => None,
            Err(message) => Some(Err(Error::named("RangeError", message))),
        }
    })
    .unwrap_or_else(|| {
        Some(Err(Error::wrong_context(
            "workflow::lock",
            crate::error::CallContext::Workflow,
        )))
    });
    let Some(lock_id) = scheduled.transpose()? else {
        halt().await;
        unreachable!("a halted replay never resumes");
    };
    let outcome = std::future::poll_fn(|cx| {
        match with_replay(|replay| replay.poll_lock(&lock_id, cx, |lock| lock.outcome.clone()))
            .flatten()
        {
            Some(outcome) => Poll::Ready(outcome),
            None => Poll::Pending,
        }
    })
    .await;
    match outcome {
        Ok((fencing_token, lease_expires_at)) => {
            with_replay(|replay| {
                replay.hold(HeldSlot {
                    lock_id: lock_id.clone(),
                    key: key.clone(),
                    fencing_token,
                    lease_expires_at,
                })
            });
            Ok(LockSlot {
                lock_id,
                key,
                concurrency: options.concurrency,
                fencing_token,
                lease_expires_at: system_time(lease_expires_at.0),
                held: true,
            })
        }
        Err((reason, max_concurrency)) => Err(sdk_error(ErrorRecord::lock_failed(
            &key,
            options.concurrency,
            &reason,
            max_concurrency,
        ))),
    }
}

/// Holds a slot on `key` while `f` runs, in workflow code, then releases
/// it and returns what `f` returned, as diesel's `transaction` returns its
/// closure's result: the closure returns a `Result` whose error type takes
/// a [`Error`], and the lock call's own failure, as [`lock`] returns it,
/// is returned in that type. The slot is released whether the closure
/// succeeds or fails.
///
/// ```ignore
/// let synced = workflow::with_lock(key, LockOptions::new(), async |slot| {
///     sync(account, slot.fencing_token()).await
/// })
/// .await?;
/// ```
///
/// A closure that can't fail returns `Ok`, naming its error type when
/// nothing else does: `Ok::<_, workflow::Error>(value)`.
///
/// `async |slot|` closures need Rust 1.85, within the crate's minimum Rust
/// version, 1.88.
///
/// Outside workflow code it returns a `NotInWorkflowContextError`.
pub async fn with_lock<T, E>(
    key: impl Into<String>,
    options: LockOptions,
    f: impl AsyncFnOnce(&LockSlot) -> Result<T, E>,
) -> Result<T, E>
where
    E: From<Error>,
{
    let slot = lock(key, options).await?;
    let output = f(&slot).await;
    slot.release().await;
    output
}

/// A slot a [`lock`] call holds. It belongs to its run: pass its
/// [`fencing_token`](LockSlot::fencing_token) to steps, not the slot.
///
/// Dropping a slot releases it without waiting for the release to be
/// recorded.
#[derive(Debug)]
pub struct LockSlot {
    lock_id: String,
    key: String,
    concurrency: u64,
    fencing_token: u64,
    lease_expires_at: SystemTime,
    /// Cleared once the slot is released.
    held: bool,
}

impl LockSlot {
    /// The lock's key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// How many calls the key lets hold a slot at once, as this call asked.
    pub fn concurrency(&self) -> u64 {
        self.concurrency
    }

    /// The slot's fencing token: unique per key and increasing with each
    /// slot the key hands out. A resource that must never see two holders
    /// at once can refuse a holder with an older token.
    pub fn fencing_token(&self) -> u64 {
        self.fencing_token
    }

    /// When the slot frees itself if it isn't given back first.
    pub fn lease_expires_at(&self) -> SystemTime {
        self.lease_expires_at
    }

    /// Gives the slot back, so the next call waiting gets it, and returns
    /// once the release is recorded.
    pub async fn release(mut self) -> LockRelease {
        self.held = false;
        let sent = with_replay(|replay| send_release(replay, &self.lock_id)).flatten();
        if sent.is_none() {
            halt().await;
            unreachable!("a halted replay never resumes");
        }
        let (released, lease_expired) = std::future::poll_fn(|cx| {
            match with_replay(|replay| replay.poll_lock(&self.lock_id, cx, |lock| lock.released))
                .flatten()
            {
                Some(release) => Poll::Ready(release),
                None => Poll::Pending,
            }
        })
        .await;
        LockRelease {
            released,
            lease_expired,
        }
    }
}

impl Drop for LockSlot {
    fn drop(&mut self) {
        // Workflow code dropped as its replay ends, or unwinding from a
        // panic, has stopped where it was.
        if !self.held || std::thread::panicking() {
            return;
        }
        with_replay(|replay| {
            if !replay.closing.get() {
                send_release(replay, &self.lock_id);
            }
        });
    }
}

/// How a [`LockSlot::release`] went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LockRelease {
    /// Whether the slot was still held.
    pub released: bool,
    /// Whether its lease had run out: the slot had gone to the next call.
    pub lease_expired: bool,
}

/// Asks the core to release a slot; `None` when the replay stopped.
fn send_release(replay: &Replay, lock_id: &str) -> Option<CommandReply> {
    replay.let_go(lock_id);
    replay.command(Command::ReleaseLock {
        lock_id: lock_id.to_owned(),
    })
}

/// An error of the SDK's, as workflow code receives it.
fn sdk_error(record: ErrorRecord) -> Error {
    Error::from_devalue(&record.to_devalue())
}
