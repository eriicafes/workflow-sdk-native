//! The claims of rate limit calls a World decides in one batch, as the
//! Workflow SDK's in-band writer groups them (`writeRate`).

use super::timers::OpenWait;
use super::*;

/// How many times a rate limit call's write is sent again for a refusal of
/// its own that decided nothing, as the SDK's `MAX_RATE_RESENDS`.
const MAX_RATE_RESENDS: u32 = 2;
/// The refusals after which nothing was decided for a rate limit call's
/// write, as the SDK's `RATE_RESEND_ERRORS`. The first is of an item behind
/// another item's refusal, which costs it no resend.
const EARLIER_POSITION_FAILED: &str = "batch-earlier-position-failed";
const UNDECIDED: [&str; 2] = ["rate-batch-deferred", "rate-decision-failed"];

/// The claim of one waiting call's slot.
pub(super) struct Claim {
    wait: OpenWait,
    /// How many times the World found it too early.
    early: usize,
    /// How many times it was written again.
    resends: u32,
}

/// The claims of calls due together.
pub(super) struct Claims {
    /// Those on the wire, or to write next.
    sending: Vec<Claim>,
    /// Those the World found too early, to write again in a moment.
    early: Vec<Claim>,
    /// The timers of those it found too early too often.
    timers: Vec<WorldCall>,
    /// The waits to complete after them.
    rest: Vec<OpenWait>,
    /// Another delivery made one of the claims, so the log is read again.
    reload: bool,
}

impl OrchestratorDelivery {
    /// Reports whether the World decides the rate limit calls of a batch as
    /// it decides a single one.
    pub(super) fn batches_rates(&self) -> bool {
        self.create_batch && self.start.capabilities().rate_events_in_batch
    }

    /// How many times the write of the rate limit call `id` will have been
    /// sent again, when `error` left it undecided and it goes out again.
    pub(super) fn resends_rate(
        &mut self,
        event_type: &str,
        id: &str,
        error: &WorldError,
        resends: u32,
    ) -> Option<u32> {
        let behind = error.sentinel == EARLIER_POSITION_FAILED;
        if !behind && !UNDECIDED.contains(&error.sentinel.as_str()) {
            return None;
        }
        let again = behind || resends < MAX_RATE_RESENDS;
        let message = if again {
            "Rate limit write refused before it was decided, sending it again"
        } else {
            "Rate limit write refused before it was decided, out of resends"
        };
        let record = LogRecord::new(LogLevel::Debug, message)
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("eventType", event_type)
            .with("correlationId", id.to_owned())
            .with("status", crate::rules::errors::status(error) as u64)
            .with("error", error.sentinel.clone())
            .with("resends", resends);
        self.log(record);
        again.then_some(if behind { resends } else { resends + 1 })
    }

    /// Claims the slots of `waits` in one batch, then completes `rest`.
    pub(super) fn claim_rates(
        &mut self,
        now: Timestamp,
        waits: Vec<OpenWait>,
        rest: Vec<OpenWait>,
    ) -> Action {
        let sending = waits
            .into_iter()
            .map(|wait| {
                self.wake_up.remove(&wait.id);
                Claim {
                    wait,
                    early: 0,
                    resends: 0,
                }
            })
            .collect();
        self.send_claims(
            now,
            Claims {
                sending,
                early: Vec::new(),
                timers: Vec::new(),
                rest,
                reload: false,
            },
        )
    }

    /// Writes the claims to send, once those the World found too early have
    /// waited.
    pub(super) fn send_claims(&mut self, now: Timestamp, mut claims: Claims) -> Action {
        if claims.sending.is_empty() {
            claims.sending = std::mem::take(&mut claims.early);
        }
        let events = claims
            .sending
            .iter()
            .map(|claim| {
                let slot = claim.wait.slot.expect("a batched claim names its slot");
                self.rate_claim(&claim.wait.id, slot, now)
            })
            .collect();
        let call = self.create_batch(events);
        self.state = State::ClaimRates(Box::new(claims));
        Action::Effects(vec![call])
    }

    /// Takes the results of the claims on the wire: those the World left
    /// undecided go out again at once, those it found too early in a moment
    /// or by a timer.
    pub(super) fn rates_claimed(
        &mut self,
        now: Timestamp,
        mut claims: Claims,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        let results = match self.take_batch(now, result) {
            Ok(results) => results,
            Err(action) => return action,
        };
        for (mut claim, result) in std::mem::take(&mut claims.sending).into_iter().zip(results) {
            let error = match result {
                Ok(result) => {
                    self.absorb(result);
                    continue;
                }
                Err(error) => error,
            };
            let id = &claim.wait.id;
            if let Some(resends) = self.resends_rate("rate_acquired", id, &error, claim.resends) {
                claim.resends = resends;
                claims.sending.push(claim);
            } else if locks::too_early(&error) {
                if self.claims_again(claim.early, now).is_some() {
                    let record = LogRecord::new(
                        LogLevel::Debug,
                        "Rate limit slot not due yet by the World clock, retrying",
                    )
                    .with("workflowRunId", self.message.run_id.0.clone())
                    .with("correlationId", id.clone())
                    .with("attempt", claim.early as u64 + 1);
                    self.log(record);
                    claim.early += 1;
                    claims.early.push(claim);
                } else {
                    let timer = self.early_claim_timer(&claim.wait, &error, now);
                    claims.timers.push(timer);
                }
            } else if error.sentinel == ENTITY_CONFLICT {
                claims.reload = true;
            } else {
                return self.refused(now, "events.create", &error);
            }
        }
        if !claims.sending.is_empty() {
            return self.send_claims(now, claims);
        }
        let backoff = claims
            .early
            .iter()
            .filter_map(|claim| self.claims_again(claim.early - 1, now))
            .min();
        if let Some(backoff) = backoff {
            self.state = State::RetryClaims(Box::new(claims));
            return Action::Wait(Timestamp(now.0 + backoff));
        }
        if claims.reload {
            return self.read_run();
        }
        if claims.timers.is_empty() {
            return self.complete_waits(now, claims.rest);
        }
        self.state = State::RearmClaim { rest: claims.rest };
        Action::Effects(claims.timers)
    }
}
