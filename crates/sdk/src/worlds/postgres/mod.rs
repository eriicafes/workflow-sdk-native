//! The Postgres World: runs stored in the tables of the Workflow SDK's
//! `@workflow/world-postgres`, and delivered by Graphile Worker jobs in its
//! shape, so its processes and this one may share a database.
//!
//! [`PostgresWorld`] is a Store ([`crate::worlds::Store`]): the core's
//! sessions decide every write, each in one Postgres transaction. Each
//! round of their reads is one round trip that takes the records' advisory
//! locks and reads them, and the commit is one more. Processes may share
//! the database.
//!
//! Its queue is Graphile Worker's: each message is a job of the task
//! `<jobPrefix>flows`, or `<jobPrefix><deploymentId>_flows` with a
//! [`Config::deployment_id`], as world-postgres names them (see
//! [`Config::flows_task`]), which the World's worker delivers to its
//! executor, or posts to the app's flow route with
//! [`Config::deliver_over_http`]. Graphile Worker for Rust names a worker's
//! tasks at compile time, so the worker claims and completes jobs with the
//! crate's queries instead, under the names the configuration makes. With
//! a deployment, each deployment's workers take only its runs' jobs, a
//! message for another deployment's run goes to that deployment's task,
//! and the World declares deployment affinity.
//!
//! Opening the World migrates its tables and Graphile Worker's and starts
//! it: starts the worker unless [`Config::skip_workers`], and queues again
//! the runs of its job prefix that have not ended, keyed by run, as
//! world-postgres's `start` does, except those parked on a hook or a wait
//! with nothing due and no delivery running. A spec 9 run's orchestrator
//! deliveries are serialized across processes by its delivery lease, and a
//! running delivery's job lock is renewed, so a crashed process's jobs are
//! delivered again after [`Config::job_lock_stale_seconds`]. Stream chunks,
//! committed event writes and runs' ends are announced with `NOTIFY`,
//! which `streams.get`, `events.subscribe` and
//! `runs.waitForTerminalStatus` listen to.
//!
//! With [`Config::data_retention`] or [`Config::metadata_retention`] set,
//! Graphile Worker's cron runs a sweep every 5 minutes that deletes the
//! data, then the records, of runs that ended longer ago than that. A run
//! the sweep deleted refuses its late writes as an ended run does.
//!
//! The World runs lock ticks, which world-postgres doesn't: a lock call
//! that waits is answered with the tick that serves its key's queue for its
//! deployment, which the runtime arms as a job of the flows task on the
//! lock tick queue. Each tick is one Graphile job, keyed `lock-tick:<id>`
//! in its own Graphile queue, so a tick has at most one job waiting, due
//! at the earliest time any arm asked for, and two workers never run it at
//! once. Its delivery decides `locks.tick` on the Store, wakes the
//! runs it handed slots to, and arms the next tick while calls wait.
//!
//! With [`Config::encryption_keys`] (or `WORKFLOW_POSTGRES_ENCRYPTION_KEYS`)
//! or [`Config::get_encryption_key_for_run`], runs are encrypted with keys
//! resolved as world-postgres resolves them: see [`EncryptionKeyEntry`].
//!
//! The World has the `analytics` feature: run, step, event, hook and wait
//! metadata read from its tables.
//!
//! ```ignore
//! let world = workflow::worlds::postgres::PostgresWorld::open_default(
//!     workflow::Registry::registered(),
//! )
//! .await?;
//! workflow::set_world(world.clone());
//! // ...
//! world.close().await;
//! ```
//!
//! What world-postgres does that this World does not: its invoke mode and
//! executor lane, which need the `invoke` capability and invocation
//! mailbox the World protocol and the runtime don't have; and the
//! migration of jobs older versions of world-postgres left in per-run
//! Graphile queues.

mod analytics;
mod codec;
mod config;
mod encryption_keys;
mod events_feed;
mod handler;
mod leases;
mod notify;
mod queue;
mod retention;
mod runner;
mod schema;
mod sql;
mod storage;
mod store;
mod streamer;
#[cfg(test)]
mod testing;
mod world;
#[cfg(test)]
mod world_vectors_tests;

pub use self::config::{
    Config, DEFAULT_CONNECTION_STRING, DEFAULT_GRAPHILE_SCHEMA, DEFAULT_HOOK_RETENTION_LIMIT,
    DEFAULT_JOB_PREFIX, DEFAULT_MAX_EVENTS, DEFAULT_QUEUE_CONCURRENCY,
    DEFAULT_RUN_LEASE_LOCK_STALE_SECONDS, DEFAULT_SCHEMA, MAX_JOB_PREFIX_LENGTH,
    UNPINNED_DEPLOYMENT_ID, job_prefix_of,
};
pub use self::encryption_keys::{
    ENCRYPTION_KEYS_ENV, EncryptionKeyEntry, EncryptionKeyFn, KeyFrom, KeyList, RootKey,
    derive_run_key, parse_encryption_keys_env,
};
pub use self::handler::webhook;
pub use self::queue::{
    COMPLETED_IDEMPOTENCY_CACHE_LIMIT, FLOWS_TASK, MAX_COALESCED_RERUNS, MAX_JOB_ATTEMPTS,
    RETENTION_SWEEP_TASK,
};
pub use self::world::PostgresWorld;
