//! The events of a run a delivery read, which the `workflow.run` span
//! counts.

use std::collections::HashSet;

use workflow_sdk_rs_core::protocol::event::Event;
use workflow_sdk_rs_core::protocol::world::WorldResult;

/// The events of the delivery's run its World calls returned.
#[derive(Default)]
pub(crate) struct RunLog {
    run_id: String,
    events: HashSet<String>,
}

impl RunLog {
    /// Reads the events in a World call's result.
    pub(crate) fn observe(&mut self, result: &WorldResult) {
        match result {
            WorldResult::Events(page) => page.data.iter().for_each(|event| self.add(event)),
            WorldResult::Event(result) => {
                result.event.iter().for_each(|event| self.add(event));
                result.events.iter().for_each(|event| self.add(event));
            }
            WorldResult::EventBatch(batch) => {
                for result in batch.results.iter().flatten() {
                    result.event.iter().for_each(|event| self.add(event));
                    result.events.iter().for_each(|event| self.add(event));
                }
                batch.events.iter().for_each(|event| self.add(event));
            }
            _ => {}
        }
    }

    /// The number of the run's events the delivery read.
    pub(crate) fn count(&self) -> usize {
        self.events.len()
    }

    fn add(&mut self, event: &Event) {
        if self.run_id.is_empty() {
            self.run_id.clone_from(&event.run_id.0);
        } else if self.run_id != event.run_id.0 {
            return;
        }
        self.events.insert(event.event_id.0.clone());
    }
}
