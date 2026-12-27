//! The work a delivery does beside its machine, the same for every host:
//! answering a health check, and telling the workflow that started a run
//! that the run ended.
//!
//! An `Aside` asks for World calls and timers as the delivery's machine
//! does, and the [`Session`](crate::session::Session) that holds it carries
//! them out: the delivery ends once its machine and its aside are done.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use sha2::{Digest, Sha256};

use crate::delivery::call_failed;
use crate::envelope::{self, Encryption, Entropy, RunKeys};
use crate::formats::{self, RunFormats};
use crate::protocol::client::ResolveData;
use crate::protocol::client::{HooksGetByTokenInput, StreamRef};
use crate::protocol::entities::Hook;
use crate::protocol::event::{EventKind, HookReceivedData, NewEvent};
use crate::protocol::ids::{EventId, RunId};
use crate::protocol::payload::Payload;
use crate::protocol::pure::Codec;
use crate::protocol::queue::{
    HealthCheckPayload, HookResumeTiming, QueueInput, QueueOptions, QueuePayload,
    WorkflowInvokePayload, workflow_queue_name,
};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{ActionId, DeliveryOutcome, LogLevel, LogRecord};
use crate::protocol::world::StreamsWriteMultiInput;
use crate::protocol::world::{
    Capabilities, DeclaredCapabilities, EventsCreateInput, EventsCreateOptions,
    RunsGetEncryptionKeyInput, RunsGetInput, WorldCall, WorldError, WorldResult,
};
use crate::protocol::{SPEC_VERSION, SPEC_VERSION_LEGACY};
use crate::rules;

/// The waits before each retry of a parent notice, in milliseconds, as the
/// Workflow SDK's `notifyParentOfRunCompletion` spaces them.
pub const NOTIFY_RETRY_DELAYS: [i64; 4] = [250, 1000, 3000, 6000];

/// How often a recorded resume's wake is queued before the notice gives up,
/// and the wait before each retry, times its attempt.
const WAKE_ATTEMPTS: u32 = 3;
const WAKE_RETRY_DELAY: i64 = 100;

/// `HOOK_RESUME_INPUT_VERSION` of `@workflow/world`, which a health check
/// answers with.
pub const HOOK_RESUME_INPUT_VERSION: u32 = 1;
/// `CHILD_RUN_COMPLETION_VERSION` of `@workflow/core`, which a health check
/// answers with.
pub const CHILD_RUN_COMPLETION_VERSION: u32 = 1;
/// `DYNAMIC_WORKFLOW_VERSION` of `@workflow/core`, which a health check of
/// a host that executes dynamic workflows answers with.
pub const DYNAMIC_WORKFLOW_VERSION: u32 = 1;

/// The resume deduplication version from which a World that attests it on
/// a hook records a named resume's payload once.
const HOOK_RESUME_DEDUP_VERSION: u32 = 1;
/// The spec version from which a run has one orchestrator at a time.
const SPEC_VERSION_SINGLE_ORCHESTRATOR: u32 = 9;

/// What an aside asks the host for.
pub(crate) enum Asked {
    /// A World call.
    Call(ActionId, WorldCall),
    /// A timer.
    Timer(ActionId, Timestamp),
}

/// The notice for the workflow that started a run, after a delivery wrote
/// the run's end.
#[derive(Clone, Debug)]
pub(crate) struct ParentNotice {
    /// The run that ended.
    pub(crate) run_id: RunId,
    /// How it ended: `completed` or `failed`.
    pub(crate) status: &'static str,
    /// The parent run.
    pub(crate) parent_run_id: RunId,
    /// The token of the parent's child-run completion hook.
    pub(crate) token: String,
    /// The hook's payload, `{ runId, status }`, as devalue text.
    pub(crate) payload: Vec<u8>,
}

/// What every aside needs of the delivery's start.
pub(crate) struct Context {
    pub(crate) capabilities: Option<DeclaredCapabilities>,
    pub(crate) spec_version: u32,
    pub(crate) codec: Codec,
    pub(crate) node_version: String,
    pub(crate) dynamic_workflows: bool,
    pub(crate) deployment_id: String,
    pub(crate) queue_prefix: String,
    pub(crate) entropy: Entropy,
}

impl Context {
    /// The World's capabilities as the core reads them.
    fn capabilities(&self) -> &Capabilities {
        DeclaredCapabilities::or_none(self.capabilities.as_ref())
    }
}

/// The work beside a delivery's machine.
pub(crate) enum Aside {
    Health(Health),
    Notify(Notify),
}

impl Aside {
    /// The aside that answers a health check.
    pub(crate) fn health(context: Context, check: HealthCheckPayload) -> Self {
        Aside::Health(Health {
            context,
            check,
            step: HealthStep::Start,
            call: None,
            public_key: None,
            outcome: None,
            logs: Vec::new(),
        })
    }

    /// The aside that tells a run's parent that the run ended.
    pub(crate) fn notify(mut context: Context, notice: ParentNotice, now: Timestamp) -> Self {
        let resume_id = new_ulid(now, &mut context.entropy);
        Aside::Notify(Notify {
            context,
            notice,
            resume_id,
            claimed: false,
            resume_requested_at: now,
            queue_publish_requested_at: None,
            wake_event_id: None,
            attempt: 0,
            wake_attempt: 0,
            step: NotifyStep::Start,
            pending: None,
            hook: None,
            logs: Vec::new(),
        })
    }

    /// Starts the aside, returning what it asks for first.
    pub(crate) fn start(
        &mut self,
        now: Timestamp,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Asked> {
        match self {
            Aside::Health(health) => health.next(now, None, new_id),
            Aside::Notify(notify) => notify.next(now, None, new_id),
        }
    }

    /// Reports whether `id` is the aside's World call or timer.
    pub(crate) fn owns(&self, id: ActionId) -> bool {
        match self {
            Aside::Health(health) => health.call == Some(id),
            Aside::Notify(notify) => notify.pending == Some(id),
        }
    }

    /// Takes the answer to its World call.
    pub(crate) fn result(
        &mut self,
        now: Timestamp,
        result: Result<WorldResult, WorldError>,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Asked> {
        match self {
            Aside::Health(health) => health.next(now, Some(result), new_id),
            Aside::Notify(notify) => notify.next(now, Some(result), new_id),
        }
    }

    /// Takes its timer's firing.
    pub(crate) fn fired(
        &mut self,
        now: Timestamp,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Asked> {
        match self {
            Aside::Health(_) => Vec::new(),
            Aside::Notify(notify) => notify.next(now, None, new_id),
        }
    }

    /// The aside's end, once it is done: the outcome it gives the delivery,
    /// when it decides one, and the records the host logs.
    pub(crate) fn done(&self) -> Option<(Option<DeliveryOutcome>, Vec<LogRecord>)> {
        match self {
            Aside::Health(health) => (health.step == HealthStep::Done)
                .then(|| (health.outcome.clone(), health.logs.clone())),
            Aside::Notify(notify) => {
                (notify.step == NotifyStep::Done).then(|| (None, notify.logs.clone()))
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HealthStep {
    Start,
    Key,
    Write,
    Close,
    Done,
}

/// Answers a health check as the Workflow SDK's `handleHealthCheckMessage`
/// does: it writes a JSON answer to the check's stream, with the public key
/// of the run the prober is about to create when it names one, then closes
/// the stream.
pub(crate) struct Health {
    context: Context,
    check: HealthCheckPayload,
    step: HealthStep,
    call: Option<ActionId>,
    public_key: Option<String>,
    outcome: Option<DeliveryOutcome>,
    logs: Vec<LogRecord>,
}

impl Health {
    fn next(
        &mut self,
        now: Timestamp,
        result: Option<Result<WorldResult, WorldError>>,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Asked> {
        self.call = None;
        let call = match (self.step, result) {
            (HealthStep::Start, _) => match self.check.probe() {
                Some(run_id) => {
                    self.step = HealthStep::Key;
                    WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput {
                        run_id: RunId::from(run_id),
                        deployment_id: self.context.deployment_id.clone(),
                    })
                }
                None => self.write(now),
            },
            (HealthStep::Key, Some(result)) => {
                match result {
                    Ok(WorldResult::EncryptionKey(Some(key))) => match run_key(&key) {
                        Some(key) => {
                            self.public_key = Some(BASE64.encode(RunKeys::new(&key).public_key()));
                        }
                        None => self.logs.push(health_key_warning(
                            &self.check.correlation_id,
                            format!(
                                "Run key material must be exactly 32 bytes, got {}",
                                key.as_bytes().len()
                            ),
                        )),
                    },
                    Ok(_) => {}
                    // The key is best-effort: the prober falls back to a
                    // key lookup.
                    Err(error) => self.logs.push(health_key_warning(
                        &self.check.correlation_id,
                        error.message,
                    )),
                }
                self.write(now)
            }
            (HealthStep::Write, Some(Ok(_))) => {
                self.step = HealthStep::Close;
                WorldCall::StreamsClose(StreamRef {
                    run_id: RunId::from(self.check.stream_run_id()),
                    name: self.check.stream_name(),
                })
            }
            (HealthStep::Close, Some(Ok(_))) => {
                self.step = HealthStep::Done;
                self.outcome = Some(DeliveryOutcome::Ack);
                return Vec::new();
            }
            (step @ (HealthStep::Write | HealthStep::Close), Some(Err(error))) => {
                let call = if step == HealthStep::Write {
                    "streams.writeMulti"
                } else {
                    "streams.close"
                };
                self.step = HealthStep::Done;
                self.outcome = Some(DeliveryOutcome::Retry {
                    message: call_failed(call, &error),
                    error: Some(Box::new(error)),
                });
                return Vec::new();
            }
            _ => return Vec::new(),
        };
        let id = new_id();
        self.call = Some(id);
        vec![Asked::Call(id, call)]
    }

    /// The write of the answer.
    fn write(&mut self, now: Timestamp) -> WorldCall {
        self.step = HealthStep::Write;
        let answer = health_answer(
            &self.check.correlation_id,
            self.context.spec_version,
            self.public_key.as_deref(),
            &self.context.node_version,
            self.context.dynamic_workflows,
            self.context.capabilities.as_ref(),
            now,
        );
        WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
            run_id: RunId::from(self.check.stream_run_id()),
            name: self.check.stream_name(),
            chunks: vec![Payload::from(answer.into_bytes())],
        })
    }
}

/// The JSON a health check answers with, its fields in the Workflow SDK's
/// order. Its `specVersion` is `spec_version`, the version the World
/// declares, as the SDK answers with the World's. Its `workflowCoreVersion` is
/// [`WORKFLOW_CORE_VERSION`](crate::protocol::WORKFLOW_CORE_VERSION), the
/// release whose formats the core reads, which callers detect a run's
/// capabilities by. It holds `nodeVersion` only for a host on Node.js, a
/// non-empty `node_version`, as the SDK leaves it out where it cannot read
/// one, and `dynamicWorkflowVersion` only for a host that executes dynamic
/// workflows. It holds `capabilities` only when the World declares them, as
/// the World declares them.
pub fn health_answer(
    correlation_id: &str,
    spec_version: u32,
    encryption_public_key: Option<&str>,
    node_version: &str,
    dynamic_workflows: bool,
    capabilities: Option<&DeclaredCapabilities>,
    now: Timestamp,
) -> String {
    let json = |value: serde_json::Value| value.to_string();
    let mut answer = format!(
        "{{\"healthy\":true,\"correlationId\":{},\"specVersion\":{spec_version},\"workflowCoreVersion\":{}",
        json(correlation_id.into()),
        json(crate::protocol::WORKFLOW_CORE_VERSION.into())
    );
    if !node_version.is_empty() {
        answer.push_str(&format!(",\"nodeVersion\":{}", json(node_version.into())));
    }
    answer.push_str(&format!(
        ",\"hookResumeInputVersion\":{HOOK_RESUME_INPUT_VERSION},\"childRunCompletionVersion\":{CHILD_RUN_COMPLETION_VERSION}"
    ));
    if dynamic_workflows {
        answer.push_str(&format!(
            ",\"dynamicWorkflowVersion\":{DYNAMIC_WORKFLOW_VERSION}"
        ));
    }
    if let Some(key) = encryption_public_key {
        answer.push_str(&format!(",\"encryptionPublicKey\":{}", json(key.into())));
    }
    if let Some(capabilities) = capabilities {
        let capabilities = serde_json::to_string(capabilities).expect("capabilities serialize");
        answer.push_str(&format!(",\"capabilities\":{capabilities}"));
    }
    answer.push_str(&format!(",\"timestamp\":{}}}", now.0));
    answer
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NotifyStep {
    /// Reading the hook by its token.
    Start,
    /// Reading the hook's run, for a hook without a resume context.
    Run,
    /// Reading the hook's run's key, for a run that published no public key.
    Key,
    /// Writing the hook_received.
    Create,
    /// Queueing the hook's run's wake.
    Wake,
    /// Waiting to try the notice again.
    Retry,
    /// Waiting to queue the wake again.
    WakeRetry,
    Done,
}

/// Tells the workflow that started a run that the run ended, as the
/// Workflow SDK's `notifyParentOfRunCompletion` does: it resumes the
/// parent's child-run completion hook with `{ runId, status }`. A hook or
/// run that is gone ends the notice, and a conflict or retryable failure
/// is tried again after 250 ms, 1 s, 3 s and 6 s before the notice gives
/// up. It never fails the delivery: its failures are records the host logs.
///
/// It resumes the hook as a client does: it reads the hook's run for a
/// hook the World answers without a resume context, and ends the notice
/// when that run ended; it seals the payload to the run's public key, or
/// encrypts it with the run's key for a run that published none, and
/// compresses it with the host's codec in a format the run reads; on a
/// World that deduplicates resumes it names the resume, so its retries
/// record the payload once; and it queues the run's wake once the payload
/// is recorded. A write the World refuses because the hook is gone or its
/// run ended ends the notice without the wake, as the SDK's resume fails
/// with `HookNotFoundError` there.
pub(crate) struct Notify {
    context: Context,
    notice: ParentNotice,
    resume_id: String,
    /// Whether the attempt's write names the resume.
    claimed: bool,
    /// When the attempt started, and when it first asked to queue the wake.
    resume_requested_at: Timestamp,
    queue_publish_requested_at: Option<Timestamp>,
    /// The hook_received the attempt's write committed.
    wake_event_id: Option<EventId>,
    attempt: usize,
    wake_attempt: u32,
    step: NotifyStep,
    pending: Option<ActionId>,
    hook: Option<Box<Hook>>,
    logs: Vec<LogRecord>,
}

impl Notify {
    fn next(
        &mut self,
        now: Timestamp,
        result: Option<Result<WorldResult, WorldError>>,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Asked> {
        self.pending = None;
        let call = match (self.step, result) {
            (NotifyStep::Start | NotifyStep::Retry, _) => {
                self.hook = None;
                self.wake_attempt = 0;
                self.claimed = false;
                self.resume_requested_at = now;
                self.queue_publish_requested_at = None;
                self.wake_event_id = None;
                // `Key` takes the hook's answer, then the run's key's.
                self.step = NotifyStep::Key;
                WorldCall::HooksGetByToken(HooksGetByTokenInput {
                    token: self.notice.token.clone(),
                    resolve_data: ResolveData::None,
                })
            }
            // The hook's answer. A hook without a resume context, which
            // always names its workflow, has its run read for it.
            (NotifyStep::Key, Some(result)) if self.hook.is_none() => match result {
                Ok(WorldResult::Hook(hook)) if hook.resume_context.workflow_name.is_empty() => {
                    let run_id = hook.run_id.clone();
                    self.hook = Some(hook);
                    self.step = NotifyStep::Run;
                    WorldCall::RunsGet(RunsGetInput {
                        run_id,
                        resolve_data: ResolveData::None,
                    })
                }
                Ok(WorldResult::Hook(hook)) => {
                    self.hook = Some(hook);
                    self.protect()
                }
                Ok(_) => return self.fail(now, "hooks.getByToken returned no hook", false, new_id),
                Err(error) => return self.failed(now, error, new_id),
            },
            // The run's answer: an ended run's hook can no longer be
            // resumed, which ends the notice, and otherwise the hook takes
            // the run's resume context.
            (NotifyStep::Run, Some(result)) => match result {
                Ok(WorldResult::Run(run)) if run.status.is_terminal() => {
                    self.step = NotifyStep::Done;
                    return Vec::new();
                }
                Ok(WorldResult::Run(run)) => {
                    self.hook
                        .as_mut()
                        .expect("the notice read its hook")
                        .resume_context = rules::resume_context(&run);
                    self.step = NotifyStep::Key;
                    self.protect()
                }
                Ok(_) => return self.fail(now, "runs.get returned no run", false, new_id),
                Err(error) => return self.failed(now, error, new_id),
            },
            // The run's key's answer.
            // A run that does not read payloads encrypted with its key gets
            // the payload unencrypted, as the Workflow SDK's resumeHook
            // writes it.
            (NotifyStep::Key, Some(result)) => match result {
                Ok(WorldResult::EncryptionKey(Some(_))) if !self.formats().encrypted => {
                    self.create(Encryption::None)
                }
                Ok(WorldResult::EncryptionKey(Some(key))) => match run_key(&key) {
                    Some(key) => self.create(Encryption::Run(&RunKeys::new(&key))),
                    None => {
                        return self.fail(
                            now,
                            &format!(
                                "the parent run's key is {} bytes, not 32",
                                key.as_bytes().len()
                            ),
                            false,
                            new_id,
                        );
                    }
                },
                Ok(_) => self.create(Encryption::None),
                Err(error) => return self.failed(now, error, new_id),
            },
            (NotifyStep::Create, Some(result)) => match result {
                Ok(result) => {
                    if let WorldResult::Event(result) = result {
                        self.wake_event_id = result.event.map(|event| event.event_id);
                    }
                    self.wake(now)
                }
                // A hook gone, or its run ended, ends the notice without
                // the wake.
                Err(error) => return self.failed(now, error, new_id),
            },
            (NotifyStep::Wake, Some(result)) => match result {
                Ok(_) => {
                    self.step = NotifyStep::Done;
                    return Vec::new();
                }
                Err(_) if self.wake_attempt + 1 < WAKE_ATTEMPTS => {
                    self.wake_attempt += 1;
                    self.step = NotifyStep::WakeRetry;
                    let id = new_id();
                    self.pending = Some(id);
                    let at = Timestamp(now.0 + WAKE_RETRY_DELAY * i64::from(self.wake_attempt));
                    return vec![Asked::Timer(id, at)];
                }
                Err(error) => {
                    return self.fail(now, &error.message, false, new_id);
                }
            },
            (NotifyStep::WakeRetry, None) => self.wake(now),
            _ => return Vec::new(),
        };
        let id = new_id();
        self.pending = Some(id);
        vec![Asked::Call(id, call)]
    }

    /// The write of the payload sealed to the public key the hook's resume
    /// context names, or else the read of the run's key.
    fn protect(&mut self) -> WorldCall {
        let hook = self.hook.as_ref().expect("the notice read its hook");
        match decode_public_key(&hook.resume_context.encryption_public_key) {
            Some(public_key) => self.create(Encryption::Sealed(&public_key)),
            None => WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput {
                run_id: hook.run_id.clone(),
                deployment_id: hook.resume_context.deployment_id.clone(),
            }),
        }
    }

    /// The payload formats the hook's run reads, as its resume context
    /// records its runtime.
    fn formats(&self) -> RunFormats {
        let context = &self
            .hook
            .as_ref()
            .expect("the notice read its hook")
            .resume_context;
        formats::run_formats(&context.workflow_core_version, &context.node_version)
    }

    /// The hook_received write, with the payload protected as given and
    /// compressed in a format the hook's run reads. The resume is named, so
    /// its retries record the payload once, when the World deduplicates
    /// resumes or attests it on the hook it answered.
    fn create(&mut self, encryption: Encryption<'_>) -> WorldCall {
        self.step = NotifyStep::Create;
        let formats = self.formats();
        let hook = self.hook.as_ref().expect("the notice read its hook");
        let compression = formats::compression_for(
            hook.resume_context.run_spec_version,
            formats,
            self.context.codec,
        );
        let payload = envelope::wrap(
            &self.notice.payload,
            compression,
            encryption,
            &mut self.context.entropy,
        );
        let mut options = EventsCreateOptions::default();
        let attested = hook.resume_capabilities.as_ref().is_some_and(|attested| {
            attested.hook_resume_dedup_version >= HOOK_RESUME_DEDUP_VERSION
        });
        // The event is written at the run's spec version, with the token
        // unless the hook is a spec 1 hook, and with the workflow's name,
        // which keys the payload, from spec 9.
        let run_spec_version = hook.resume_context.run_spec_version;
        let legacy = hook.spec_version <= SPEC_VERSION_LEGACY;
        self.claimed = (self.context.capabilities().hook_resume_dedup || attested) && !legacy;
        if self.claimed {
            options.resume_id = Some(self.resume_id.clone());
            options.resume_payload_digest = Some(hex(&Sha256::digest(&payload)));
        }
        WorldCall::EventsCreate(Box::new(EventsCreateInput {
            run_id: hook.run_id.clone(),
            event: NewEvent {
                kind: EventKind::HookReceived(HookReceivedData {
                    payload: Some(Payload::from(payload)),
                    workflow_name: if !legacy
                        && run_spec_version >= SPEC_VERSION_SINGLE_ORCHESTRATOR
                    {
                        hook.resume_context.workflow_name.clone()
                    } else {
                        String::new()
                    },
                    token: if legacy {
                        String::new()
                    } else {
                        hook.token.clone()
                    },
                }),
                correlation_id: hook.hook_id.0.clone(),
                occurred_at: None,
                consumed_through: None,
                spec_version: match run_spec_version {
                    0 => SPEC_VERSION,
                    version => version.min(SPEC_VERSION),
                },
            },
            options,
        }))
    }

    /// The wake of the hook's run, which it addresses from the hook's
    /// resume context without reading the run, as the Workflow SDK's
    /// `resumeHook` queues it: with the run's trace context, the
    /// hook_received the attempt committed and the resume's timing, and
    /// keyed by the named resume only for a run of a spec version before
    /// one orchestrator at a time, since a key could be taken by a delivery
    /// already ending and lose the wake.
    fn wake(&mut self, now: Timestamp) -> WorldCall {
        self.step = NotifyStep::Wake;
        let queue_publish_requested_at = *self.queue_publish_requested_at.get_or_insert(now);
        let hook = self.hook.as_ref().expect("the notice read its hook");
        let run_spec_version = hook.resume_context.run_spec_version;
        let spec_version = if run_spec_version == 0 {
            SPEC_VERSION_LEGACY
        } else {
            run_spec_version
        };
        let idempotency_key = if self.claimed && spec_version < SPEC_VERSION_SINGLE_ORCHESTRATOR {
            format!("hook-{}", self.resume_id)
        } else {
            String::new()
        };
        let deployment_id = if self.context.capabilities().deployment_affinity {
            hook.resume_context.deployment_id.clone()
        } else {
            String::new()
        };
        WorldCall::Queue(Box::new(QueueInput {
            queue_name: workflow_queue_name(
                &self.context.queue_prefix,
                &hook.resume_context.workflow_name,
            ),
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: hook.run_id.clone(),
                run_spec_version,
                trace_carrier: hook.resume_context.trace_carrier.clone(),
                wake_event_id: self.wake_event_id.clone(),
                hook_resume_timing: Some(HookResumeTiming {
                    resume_requested_at_ms: self.resume_requested_at,
                    queue_publish_requested_at_ms: queue_publish_requested_at,
                    strategy: "sequential".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            opts: QueueOptions {
                deployment_id,
                idempotency_key,
                spec_version: Some(spec_version),
                ..Default::default()
            },
        }))
    }

    /// Takes a failed call: a hook or run that is gone ends the notice, a
    /// conflict or retryable failure is tried again, and any other ends it
    /// with an error.
    fn failed(
        &mut self,
        now: Timestamp,
        error: WorldError,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Asked> {
        if matches!(
            error.sentinel.as_str(),
            "hook_not_found" | "hook_not_active" | "run_expired"
        ) {
            self.step = NotifyStep::Done;
            return Vec::new();
        }
        let retryable = error.sentinel == "entity_conflict" || retryable(&error);
        self.fail(now, &error.message, retryable, new_id)
    }

    /// Tries the notice again after its next delay when `retryable` and
    /// one is left, and otherwise ends it with an error.
    fn fail(
        &mut self,
        now: Timestamp,
        message: &str,
        retryable: bool,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Asked> {
        if retryable && let Some(delay) = NOTIFY_RETRY_DELAYS.get(self.attempt) {
            self.attempt += 1;
            self.step = NotifyStep::Retry;
            let id = new_id();
            self.pending = Some(id);
            return vec![Asked::Timer(id, Timestamp(now.0 + delay))];
        }
        self.step = NotifyStep::Done;
        self.logs.push(
            LogRecord::new(
                LogLevel::Error,
                "Failed to resume the parent workflow's child-run completion hook. A parent waiting on this run notices it finished at its next safety-net check.",
            )
            .with("workflowRunId", self.notice.run_id.0.clone())
            .with("parentRunId", self.notice.parent_run_id.0.clone())
            .with("status", self.notice.status)
            .with("error", message),
        );
        Vec::new()
    }
}

/// The warning the Workflow SDK's health check logs when it cannot derive
/// the probed run's public key.
fn health_key_warning(correlation_id: &str, error: String) -> LogRecord {
    LogRecord::new(
        LogLevel::Warn,
        "Health check could not derive a run public key; the caller will fall back to a key lookup",
    )
    .with("correlationId", correlation_id)
    .with("error", error)
}

/// Whether a World error is one the Workflow SDK retries: a throttle, a
/// server failure, or a call that timed out or never produced an answer.
fn retryable(error: &WorldError) -> bool {
    use crate::protocol::world::WorldErrorCode;
    error.sentinel == "throttled"
        || matches!(
            error.code,
            WorldErrorCode::ResourceExhausted
                | WorldErrorCode::Internal
                | WorldErrorCode::DeadlineExceeded
                | WorldErrorCode::Cancelled
        )
}

/// A 32-byte run key, or `None` for a key of another length.
fn run_key(key: &Payload) -> Option<[u8; 32]> {
    key.as_bytes().try_into().ok()
}

/// A run's public key from its base64, or `None` when it is empty or not a
/// 32-byte key.
pub(crate) fn decode_public_key(encoded: &str) -> Option<[u8; 32]> {
    if encoded.is_empty() {
        return None;
    }
    BASE64.decode(encoded).ok()?.try_into().ok()
}

/// Lowercase hex.
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[usize::from(byte >> 4)] as char);
        out.push(DIGITS[usize::from(byte & 15)] as char);
    }
    out
}

/// A ULID of `now` and random bits from `entropy`.
fn new_ulid(now: Timestamp, entropy: &mut Entropy) -> String {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let mut random = [0u8; 10];
    entropy.fill(&mut random);
    let mut value = u128::from(now.0.max(0) as u64 & ((1 << 48) - 1));
    for byte in random {
        value = (value << 8) | u128::from(byte);
    }
    (0..26)
        .rev()
        .map(|index| ALPHABET[((value >> (index * 5)) & 31) as usize] as char)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mints_ulids_of_their_time() {
        let mut entropy = Entropy::new([7; 32]);
        let ulid = new_ulid(Timestamp(1_469_918_176_385), &mut entropy);
        assert_eq!(ulid.len(), 26);
        assert_eq!(&ulid[..10], "01ARYZ6S41");
    }

    #[test]
    fn answers_health_checks_with_the_sdk_fields() {
        let answer = health_answer(
            "c1",
            11,
            Some("a2V5"),
            "",
            false,
            Some(&Capabilities::default().into()),
            Timestamp(5),
        );
        assert_eq!(
            answer,
            r#"{"healthy":true,"correlationId":"c1","specVersion":11,"workflowCoreVersion":"5.13.0","hookResumeInputVersion":1,"childRunCompletionVersion":1,"encryptionPublicKey":"a2V5","capabilities":{},"timestamp":5}"#
        );
        let answer = health_answer("c1", 9, None, "24.11.0", true, None, Timestamp(5));
        assert_eq!(
            answer,
            r#"{"healthy":true,"correlationId":"c1","specVersion":9,"workflowCoreVersion":"5.13.0","nodeVersion":"24.11.0","hookResumeInputVersion":1,"childRunCompletionVersion":1,"dynamicWorkflowVersion":1,"timestamp":5}"#
        );
    }

    #[test]
    fn answers_health_checks_with_capabilities_as_declared() {
        let declared = r#"{"locks":"yes","inBandFence":true,"custom":{"b":1,"a":[null,1.5]}}"#;
        let declared: DeclaredCapabilities = serde_json::from_str(declared).unwrap();
        assert!(declared.capabilities().in_band_fence);
        assert!(!declared.capabilities().locks);
        let answer = health_answer("c1", 9, None, "", false, Some(&declared), Timestamp(5));
        assert_eq!(
            answer,
            r#"{"healthy":true,"correlationId":"c1","specVersion":9,"workflowCoreVersion":"5.13.0","hookResumeInputVersion":1,"childRunCompletionVersion":1,"capabilities":{"locks":"yes","inBandFence":true,"custom":{"b":1,"a":[null,1.5]}},"timestamp":5}"#
        );
    }
}
