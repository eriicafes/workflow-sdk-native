//! The live feed of a run's events, `events.subscribe`.

use super::*;
use futures_util::stream::BoxStream;
use workflow_sdk_rs_core::protocol::ids::RunId;

/// The arguments of `events.subscribe`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventsSubscribeInput {
    /// The run.
    pub run_id: RunId,
    /// The slot the subscriber holds: the number of the run's events it
    /// has read. The feed starts with the event after it.
    pub after_slot: u64,
}

/// A live feed of a run's events, in log order, each event once and none
/// skipped while it is healthy, with their data. The World ends it, after
/// an error item when a transport failed it, whenever it stops delivering;
/// dropping it unsubscribes. Best effort: the reader still reads the log,
/// and takes a fed event only when it is the next slot it expects.
pub type EventFeed = BoxStream<'static, Result<Event, WorldError>>;
