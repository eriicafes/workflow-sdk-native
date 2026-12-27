//! Abort controllers: the Workflow SDK's `AbortController` in workflow
//! code, as commands.
//!
//! A controller is a system hook whose token is `abrt_` and a ULID drawn
//! from the run's seed, the ULID drawn before the hook's ID, as the SDK's
//! constructor draws them. Workflow code that aborts it sends
//! [`Command::Abort`]; the orchestrator records the abort as the SDK's
//! suspension does, after the pass's hook creations: a `hook_received` of
//! `{ aborted: true, reason }` on the hook, then that payload as one frame
//! of the controller's stream `strm_<ULID>_system_abort`, which it closes,
//! so steps that hold the signal stop while they run. The stream write is
//! best-effort: the hook's payload is the record.
//!
//! The replay hands the workflow the abort where the log holds the hook's
//! first `hook_received`, as [`Job::Aborted`] with its reason; the hook's
//! creation and any later receipt are the core's own. Step code that
//! aborts a controller it was handed records the abort itself, with the
//! payload and stream the core gives it ([`CommandReply::AbortRecord`]).
//!
//! [`Command::Abort`]: crate::protocol::worker::Command::Abort
//! [`Job::Aborted`]: crate::protocol::worker::Job::Aborted
//! [`CommandReply::AbortRecord`]: crate::protocol::worker::CommandReply::AbortRecord

use super::hooks::{HookOptions, rejected};
use super::{OrchestratorDelivery, State};
use crate::delivery::{Action, devalue_text};
use crate::devalue;
use crate::protocol::client::StreamRef;
use crate::protocol::event::{EventKind, HookReceivedData};
use crate::protocol::ids::RunId;
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{
    ABORT_TOKEN_PREFIX, CommandReply, StepInvocation, abort_stream_name,
};
use crate::protocol::worker::{ErrorClass, LogLevel, LogRecord};
use crate::protocol::world::{StreamsWriteMultiInput, WorldCall, WorldError, WorldResult};

use super::hooks::HookWrites;
use super::{ENTITY_CONFLICT, IN_BAND_SUPERSEDED, RUN_EXPIRED};

/// Where the record of an abort stands.
pub(super) enum AbortStage {
    /// Its `hook_received` is being written; the frame follows.
    Event { frame: Payload },
    /// Its frame is being written to the stream.
    Write,
    /// Its stream is being closed.
    Close,
}

impl OrchestratorDelivery {
    /// Answers `CreateAbortController`: draws the controller's ULID, then
    /// creates its system hook.
    pub(super) fn create_abort_controller(&mut self) -> Result<CommandReply, String> {
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        let ulid = pass.seed.ulid().map_err(|error| error.to_string())?;
        let reply = self.create_hook(HookOptions {
            token: Some(format!("{ABORT_TOKEN_PREFIX}{ulid}")),
            metadata: None,
            webhook: false,
            force: false,
            system: true,
            token_retention_until: None,
            retention_option: None,
        })?;
        Ok(match reply {
            CommandReply::HookCreated { hook_id, token } => CommandReply::AbortControllerCreated {
                hook_id,
                stream_name: abort_stream_name(&token),
                token,
            },
            reply => reply,
        })
    }

    /// Answers `Abort` from workflow code: the pass records the abort,
    /// unless the log or the pass already holds it.
    pub(super) fn abort(
        &mut self,
        token: String,
        reason: Option<EncodedValue>,
    ) -> Result<CommandReply, String> {
        let pass = self
            .pass
            .as_ref()
            .expect("a replaying orchestrator has a pass");
        let Some(index) = pass
            .hooks
            .iter()
            .position(|hook| hook.token == token && token.starts_with(ABORT_TOKEN_PREFIX))
        else {
            return Err(format!(
                "the workflow created no abort controller with token \"{token}\""
            ));
        };
        let id = pass.hooks[index].id.0.clone();
        let recorded = self.log.events.iter().any(|event| {
            event.correlation_id == id && matches!(event.kind, EventKind::HookReceived(_))
        });
        let hook = &mut self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass")
            .hooks[index];
        if recorded || hook.abort.is_some() {
            return Ok(CommandReply::Ok);
        }
        let payload = devalue::abort_payload(reason.as_ref().map(devalue_text))
            .map_err(|error| format!("the abort's reason: {error}"))?;
        hook.abort = Some(payload);
        Ok(CommandReply::Ok)
    }

    /// Writes the next abort the pass recorded, after its hooks' creations
    /// and disposals: its `hook_received`. `None` once none is left.
    pub(super) fn write_abort(&mut self, writes: &mut HookWrites) -> Option<WorldCall> {
        while let Some(hook) = writes.pass.hooks.get_mut(writes.aborting) {
            writes.aborting += 1;
            let Some(payload) = hook.abort.take() else {
                continue;
            };
            if hook.dispose || writes.skipped.contains(&hook.id.0) {
                continue;
            }
            let (id, token) = (hook.id.0.clone(), hook.token.clone());
            let wrapped = self.wrap(payload.as_bytes());
            let mut frame = Vec::with_capacity(4 + wrapped.as_bytes().len());
            frame.extend_from_slice(&(wrapped.as_bytes().len() as u32).to_be_bytes());
            frame.extend_from_slice(wrapped.as_bytes());
            writes.abort = Some(AbortStage::Event {
                frame: Payload::from(frame),
            });
            writes.abort_token = token.clone();
            writes.abort_id = id.clone();
            let kind = EventKind::HookReceived(HookReceivedData {
                payload: Some(wrapped),
                token,
                ..Default::default()
            });
            let event = self.new_event(kind, id);
            return Some(self.create_event(event));
        }
        None
    }

    /// Takes the result of a write of an abort's record, and makes the
    /// next.
    pub(super) fn abort_written(
        &mut self,
        now: Timestamp,
        mut writes: HookWrites,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        let stream = StreamRef {
            run_id: RunId(self.run().run_id.0.clone()),
            name: abort_stream_name(&writes.abort_token),
        };
        let next = match (writes.abort.take(), result) {
            (Some(AbortStage::Event { frame }), Some(Ok(WorldResult::Event(result)))) => {
                self.merge(*result);
                writes.abort = Some(AbortStage::Write);
                Some(WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                    run_id: stream.run_id,
                    name: stream.name,
                    chunks: vec![frame],
                }))
            }
            // As the SDK's abort: a run that ended skips it.
            (Some(AbortStage::Event { .. }), Some(Err(error)))
                if error.sentinel == ENTITY_CONFLICT || error.sentinel == RUN_EXPIRED =>
            {
                if !self.sandboxed() {
                    let message = "Workflow run already completed, skipping abort";
                    self.log_conflict(message, &writes.abort_id, &error);
                }
                None
            }
            (Some(AbortStage::Event { .. }), Some(Err(error)))
                if error.sentinel == IN_BAND_SUPERSEDED =>
            {
                return self.superseded(&error);
            }
            (Some(AbortStage::Event { .. }), Some(Err(error))) if writes.end.is_some() => {
                return self.hook_drain_failed(now, writes, error.message);
            }
            (Some(AbortStage::Event { .. }), Some(Err(error))) => {
                return self.refused("events.create", &error);
            }
            (Some(AbortStage::Event { .. }), _) => {
                return crate::delivery::retry("events.create returned no event");
            }
            (Some(AbortStage::Write), Some(Ok(_))) => {
                writes.abort = Some(AbortStage::Close);
                Some(WorldCall::StreamsClose(stream))
            }
            // The stream is best-effort: the hook's payload is the record.
            (Some(AbortStage::Write | AbortStage::Close), Some(Err(_))) => {
                let message = if self.sandboxed() {
                    "QuickJS runtime: failed to write abort stream packet"
                } else {
                    "Failed to write abort stream packet, hook event will provide fallback"
                };
                let record = LogRecord::new(LogLevel::Debug, message)
                    .with("workflowRunId", self.message.run_id.0.clone())
                    .with("correlationId", writes.abort_id.clone());
                self.log(record);
                None
            }
            (Some(AbortStage::Write | AbortStage::Close), _) | (None, _) => None,
        };
        if let Some(call) = next {
            self.state = State::WriteAborts(Box::new(writes));
            return Action::Effects(vec![call]);
        }
        self.write_hooks(now, writes)
    }
}

/// Answers `Abort` from step code: the payload and stream the step
/// records the abort with.
pub(crate) fn step_abort(
    invocation: &StepInvocation,
    token: String,
    reason: Option<EncodedValue>,
) -> CommandReply {
    if !token.starts_with(ABORT_TOKEN_PREFIX) {
        return rejected(
            ErrorClass::FatalError,
            "internal",
            format!("internal error: token \"{token}\" is not an abort controller's"),
            Vec::new(),
        );
    }
    match devalue::abort_payload(reason.as_ref().map(devalue_text)) {
        Ok(payload) => CommandReply::AbortRecord {
            stream_name: abort_stream_name(&token),
            token,
            payload: EncodedValue::from_devalue(payload.as_bytes()),
            wake: !invocation.inline,
        },
        Err(error) => rejected(
            ErrorClass::FatalError,
            "internal",
            format!("internal error: unreadable abort reason: {error}"),
            Vec::new(),
        ),
    }
}
