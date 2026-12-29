//! The Local World: runs stored on disk, in the database the Workflow SDK's
//! `@workflow/world-local` keeps, so its CLI and web UI read them.
//!
//! [`LocalWorld`] stores every run in `world.db` in its data directory and
//! decides each write in a SQLite transaction, as world-local does, so
//! processes may share a data directory. Opening a data directory recovers
//! what an earlier process left, as world-local does after a restart: it
//! releases the steps left running and queues the tag's unfinished runs
//! again, on the queue namespace each run's start recorded. Only one
//! process should run workflows on a data directory and tag at a time.
//!
//! Its queue is in memory and its executor executes the deliveries in this
//! process, as world-local's queue does: at most
//! [`Config::queue_concurrency`] at once, a run's orchestrator deliveries
//! one at a time (so it declares `maxConcurrency`), failed deliveries
//! retried and a message dropped after 256 deliveries.
//! [`World::close`](crate::worlds::World::close) stops it and waits for the deliveries running.
//!
//! There is no loopback HTTP queue and no queue auth key: the SDK's CLI and
//! web UI read and write `world.db` directly, but a resume, wake or replay
//! they make there is queued on world-local's own queue, which a Rust
//! process does not receive, so it reaches a running Rust app only once
//! the app restarts and recovers the run. Tools that go through the World
//! Remote RPC this World serves ([`rpc::Server`](crate::rpc::Server)) reach the running app.
//!
//! Its client calls read the database as world-local's do, analytics
//! included unless [`Config::analytics`] turns them off. Every write the
//! World commits signals the waiters in this process:
//! `runs.waitForTerminalStatus`, a read of a stream's chunks that asks to
//! wait and the live feed of `events.subscribe` wake on it, and on another
//! process's write, which they notice from the database's data version
//! every 100 ms.
//!
//! ```ignore
//! let world = workflow::worlds::local::LocalWorld::open_default(workflow::Registry::registered())?;
//! workflow::set_world(world.clone());
//! ```

mod analytics;
mod codec;
mod db;
mod handler;
mod records;
mod recovery;
mod retention;
mod schema;
mod storage;
mod store;
mod streamer;
mod world;
#[cfg(test)]
mod world_vectors_tests;

pub use self::db::Config;
pub use self::handler::webhook;
pub use self::world::{BASE_URL_ENV, LocalWorld};
