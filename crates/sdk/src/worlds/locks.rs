//! A World's lock ticks.

use super::*;

/// The lock tick method of a World that declares `lockTicks`, as the
/// Workflow SDK's `WorldLocks`.
pub trait WorldLocks: Send + Sync {
    /// Runs a lock tick: hands free slots of the tick's lock queue to its waiting calls, and names the next tick while calls still wait.
    fn tick(&self, input: LocksTickInput) -> BoxFuture<'_, Result<LockTickResult, WorldError>>;
}
