//! What a delivery sends beside the inline steps it runs once their creation
//! committed: the messages of the steps created with them, and the creation
//! batches of a fan-out wider than one write, as the Workflow SDK's
//! `trackInFlightCreation` and `commitInChunks` have it.

use super::*;

/// The sends and creation batches of a fan-out that no World answered yet.
#[derive(Default)]
pub(super) struct FanOut {
    /// The step messages to send beside the steps.
    sends: Vec<WorldCall>,
    /// How many of them are on their way.
    sending: usize,
    /// The creation batches behind the one the inline steps started from.
    chunks: VecDeque<Vec<NewEvent>>,
    /// The batch on the wire, with what taking its answer needs.
    chunk: Option<SentBatch>,
    /// How the delivery ends since one of them failed.
    failure: Option<Box<(State, Action)>>,
    /// A creation batch failed whole, so the delivery's count of the log is
    /// no longer the World's: it writes nothing more.
    lost: bool,
}

/// What [`OrchestratorDelivery::written_batch`] knows of a batch it sent.
#[derive(Default)]
pub(super) struct SentBatch {
    single: bool,
    attributes: Vec<bool>,
    items: Vec<(&'static str, String)>,
}

impl FanOut {
    /// Reports whether a creation batch is on the wire or waits to go out.
    pub(super) fn creates(&self) -> bool {
        self.chunk.is_some() || !self.chunks.is_empty()
    }

    /// Reports whether anything is to be answered.
    fn busy(&self) -> bool {
        self.creates() || self.sending > 0 || !self.sends.is_empty()
    }
}

impl OrchestratorDelivery {
    /// Has the batches behind a fan-out's first go out while its inline
    /// steps run.
    pub(super) fn create_beside(&mut self, chunks: Vec<Vec<NewEvent>>) {
        self.fan_out.chunks.extend(chunks);
    }

    /// Has the step messages the delivery owes go out while its inline steps
    /// run.
    pub(super) fn send_beside(&mut self, now: Timestamp) {
        let calls = self.step_messages(now);
        self.fan_out.sends.extend(calls);
    }

    /// Takes the messages to send beside the running steps.
    pub(crate) fn take_sends(&mut self) -> Vec<WorldCall> {
        self.fan_out.sending += self.fan_out.sends.len();
        std::mem::take(&mut self.fan_out.sends)
    }

    /// Reports whether a write of the channel or a send or creation of a
    /// fan-out is to be answered.
    pub(crate) fn settles(&self) -> bool {
        self.channel_busy() || self.fan_out.busy()
    }

    /// The next creation batch of the fan-out, when none is on the wire.
    pub(super) fn next_chunk(&mut self) -> Option<WorldCall> {
        if self.fan_out.chunk.is_some() {
            return None;
        }
        let chunk = self.fan_out.chunks.pop_front()?;
        let before = self.swap_batch(SentBatch::default());
        let call = self.create_batch(chunk);
        self.fan_out.chunk = Some(self.swap_batch(before));
        Some(call)
    }

    fn swap_batch(&mut self, batch: SentBatch) -> SentBatch {
        SentBatch {
            single: std::mem::replace(&mut self.batch_single, batch.single),
            attributes: std::mem::replace(&mut self.batch_attributes, batch.attributes),
            items: std::mem::replace(&mut self.batch_items, batch.items),
        }
    }

    /// Takes the answer to the fan-out's creation batch on the wire, whose
    /// steps' messages go out at once. A batch that failed is the last.
    pub(super) fn chunk_created(
        &mut self,
        now: Timestamp,
        batch: SentBatch,
        result: Result<WorldResult, WorldError>,
    ) {
        let before = self.swap_batch(batch);
        self.fan_out.lost |= result.is_err();
        let written = self.keeping_state(|this| this.written_batch(now, Some(result), false));
        self.swap_batch(before);
        match written {
            Ok(()) => self.send_beside(now),
            Err(failure) => {
                self.fan_out.chunks.clear();
                // As the SDK's delivery, which asks first whether its writer
                // is superseded, whatever failed before.
                if self.refused_by_fence {
                    self.fan_out.failure = Some(failure);
                } else {
                    self.fan_out.failure.get_or_insert(failure);
                }
            }
        }
    }

    /// Takes the fan-out's creation batch on the wire.
    pub(super) fn take_chunk(&mut self) -> Option<SentBatch> {
        self.fan_out.chunk.take()
    }

    /// Takes the answer to the messages of `steps` sent beside the running
    /// steps. Those that failed are owed again.
    pub(crate) fn sent_beside(
        &mut self,
        now: Timestamp,
        steps: Vec<Option<StepId>>,
        result: Result<WorldResult, WorldError>,
    ) {
        self.fan_out.sending -= 1;
        for (at, step) in steps.iter().enumerate() {
            let failed = match &result {
                Ok(WorldResult::QueuedBatch(items)) => items.get(at).is_none_or(Result::is_err),
                result => result.is_err(),
            };
            if let Some(step) = step.as_ref().filter(|_| failed) {
                self.queued.remove(&step.0);
            }
        }
        let sent = self.keeping_state(|this| this.queued(now, std::iter::once(result)));
        if let Err(failure) = sent {
            self.fan_out.failure.get_or_insert(failure);
        }
    }

    /// Runs `take` with the delivery's state unchanged by it, and returns
    /// the state an action it failed with goes on from.
    fn keeping_state(
        &mut self,
        take: impl FnOnce(&mut Self) -> Result<(), Action>,
    ) -> Result<(), Box<(State, Action)>> {
        let state = std::mem::replace(&mut self.state, State::ReadRun);
        let result = take(self);
        let after = std::mem::replace(&mut self.state, state);
        result.map_err(|action| Box::new((after, action)))
    }

    /// Has the delivery wait, before it goes on from its inline steps, for
    /// what it sends beside them, and end when one failed.
    pub(super) fn settle_fan_out(&mut self) -> Option<Action> {
        if self.fan_out.busy() {
            return Some(self.drain_channel(State::DrainFanOut));
        }
        self.fan_out_failed()
    }

    /// Reports whether a creation batch failed whole: the delivery then drops
    /// its inline outcomes, as the SDK's writer refuses every write behind
    /// it.
    pub(super) fn creations_lost(&self) -> bool {
        self.fan_out.lost
    }

    /// Goes on without the inline outcome whose write waited behind a
    /// creation batch that failed whole. `None` when the held calls go out.
    pub(crate) fn drop_held_outcome(&mut self, now: Timestamp) -> Option<Action> {
        let drops = self.creations_lost() && matches!(self.state, State::InlineOutcome { .. });
        drops.then(|| self.write_next_outcome(now))
    }

    /// How the delivery ends since something it sent beside its inline steps
    /// failed.
    pub(crate) fn fan_out_failed(&mut self) -> Option<Action> {
        let (state, action) = *self.fan_out.failure.take()?;
        self.state = state;
        Some(action)
    }
}
