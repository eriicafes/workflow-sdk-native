//! Hook resumes, as the Workflow SDK's `resumeHook` makes them: the payload
//! sealed to the run's public key, its `hook_received` written durably with
//! a resume ID and payload digest on a World that deduplicates resumes, the
//! run's wake published after the write, and a token another run took over
//! while the resume was in flight followed to its new owner.

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use sha2::{Digest, Sha256};
use workflow_sdk_rs_core::envelope::{Encryption, RunKeys};
use workflow_sdk_rs_core::formats::{compression_for, run_formats};
use workflow_sdk_rs_core::protocol::SPEC_VERSION;
use workflow_sdk_rs_core::protocol::entities::Hook;
use workflow_sdk_rs_core::protocol::event::{CreateEventRequest, EventKind, HookReceivedData};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_sdk_rs_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, WorldError, WorldErrorCode,
};

use crate::Error;
use crate::client::{Client, queue_prefix, ulid, wrap_compressed};
use crate::runs::retryable;
use crate::worlds::{HooksGetByTokenInput, world_error};

/// How many times one resume follows its token to a new owner before it
/// gives up, as the Workflow SDK's `MAX_FORCE_CLAIM_REDIRECTS` bounds it.
const MAX_FORCE_CLAIM_REDIRECTS: u32 = 3;

/// How many times a lookup right after a redirect is tried again when it
/// finds no hook yet, 50 ms apart.
const MAX_LOOKUPS_AFTER_REDIRECT: u32 = 5;

/// How many times a deduplicated `hook_received` write that failed
/// retryably is sent in all, 100 ms more apart each time.
const WRITE_ATTEMPTS: u32 = 3;

/// The delays before a wake that failed retryably is published again, as
/// the Workflow SDK's `HOOK_WAKE_RETRY_DELAYS_MS` spaces them.
const WAKE_RETRY_DELAYS: [u64; 2] = [25, 100];

/// The key a payload written into a run is encrypted with: sealed to the
/// run's public key, or, for a run that publishes none, its own key.
#[derive(Clone)]
pub(crate) enum WriteKey {
    /// The run's payloads are not encrypted.
    None,
    /// The run's key, for a run that publishes no public key.
    Run(RunKeys),
    /// The run's public key.
    Sealed([u8; 32]),
}

impl WriteKey {
    /// Returns the key of a payload written into a run that publishes
    /// `public_key`, in base64, as the Workflow SDK chooses it: sealed to the public key, which needs no read of the run's key,
    /// and otherwise encrypted with the run's key when it has one.
    pub(crate) async fn for_run(
        client: &Client,
        run_id: &RunId,
        deployment_id: &str,
        public_key: &str,
    ) -> Result<Self, Error> {
        if let Some(key) = decode_public_key(public_key) {
            return Ok(WriteKey::Sealed(key));
        }
        Ok(match client.run_keys(run_id, deployment_id).await? {
            Some(keys) => WriteKey::Run(keys),
            None => WriteKey::None,
        })
    }

    /// The envelope's encryption with this key.
    pub(crate) fn encryption(&self) -> Encryption<'_> {
        match self {
            WriteKey::None => Encryption::None,
            WriteKey::Run(keys) => Encryption::Run(keys),
            WriteKey::Sealed(key) => Encryption::Sealed(key),
        }
    }
}

/// Decodes a run's public key from base64, or `None` when it has none.
pub(crate) fn decode_public_key(text: &str) -> Option<[u8; 32]> {
    if text.is_empty() {
        return None;
    }
    STANDARD.decode(text).ok()?.try_into().ok()
}

/// Returns the hex SHA-256 of a resume's payload, which a World that
/// deduplicates resumes compares a repeat of the resume with.
pub(crate) fn resume_digest(payload: &[u8]) -> String {
    Sha256::digest(payload)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Resumes the hook that holds `token` with devalue text, as one logical
/// resume named `resume_id`, a new ULID when `None`, and returns the hook
/// it reached.
///
/// The payload is wrapped for the hook's run each time: sealed to its
/// public key, and compressed when the run decodes compressed payloads.
/// When another run takes the token over while the resume is in flight,
/// the World refuses the write with `hook_force_claimed`, or as not found,
/// and the resume follows the token to its new owner, up to 3 times.
/// A hook that is gone fails as `HookNotFoundError`.
pub(crate) async fn resume_text(
    client: &Client,
    token: &str,
    text: &str,
    resume_id: Option<String>,
) -> Result<Hook, WorldError> {
    crate::telemetry::hook_resume(token, resume_traced(client, token, text, resume_id)).await
}

/// Resumes a hook, in the resume's `hook.resume` span.
async fn resume_traced(
    client: &Client,
    token: &str,
    text: &str,
    resume_id: Option<String>,
) -> Result<Hook, WorldError> {
    let resume_id = resume_id.unwrap_or_else(ulid);
    let mut target: Option<Hook> = None;
    let mut redirects = 0;
    let mut lookups_after_redirect = 0;
    loop {
        let hook = match target.take() {
            Some(hook) => hook,
            None => match lookup(client, token).await {
                Ok(hook) => hook,
                Err(error)
                    if is_gone(&error)
                        && redirects > 0
                        && lookups_after_redirect < MAX_LOOKUPS_AFTER_REDIRECT =>
                {
                    // The World's lookup can trail the transfer it just
                    // finished.
                    lookups_after_redirect += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                Err(error) if is_gone(&error) => return Err(hook_not_found()),
                Err(error) => return Err(error),
            },
        };
        let key = WriteKey::for_run(
            client,
            &hook.run_id,
            &hook.resume_context.deployment_id,
            &hook.resume_context.encryption_public_key,
        )
        .await
        .map_err(|error| world_error(WorldErrorCode::Internal, error.to_string()))?;
        // The payload uses only the formats the run reads, as the Workflow
        // SDK's resumeHook detects them from its recorded runtime.
        let context = &hook.resume_context;
        let formats = run_formats(&context.workflow_core_version, &context.node_version);
        let compression =
            compression_for(context.run_spec_version, formats, crate::limits::codec());
        let encryption = match key.encryption() {
            Encryption::Run(_) if !formats.encrypted => Encryption::None,
            encryption => encryption,
        };
        let payload = wrap_compressed(text, compression, encryption);
        let error = match deliver(client, &hook, payload, Some(resume_id.clone())).await {
            Ok(()) => return Ok(hook),
            Err(error) => error,
        };
        let claimed = error.sentinel == "hook_force_claimed";
        if redirects >= MAX_FORCE_CLAIM_REDIRECTS {
            if claimed {
                return Err(world_error(
                    WorldErrorCode::Conflict,
                    format!(
                        "hook token \"{token}\" changed owner {redirects} times during the resume"
                    ),
                ));
            }
            return Err(gone_as_not_found(error));
        }
        if claimed {
            // The World finished the transfer before it answered, so the
            // token now names the run that claimed it.
            redirects += 1;
            lookups_after_redirect = 0;
            continue;
        }
        if is_gone(&error) {
            // A finished run that kept its token can be taken over without
            // a write for the resume to be refused with, so the token is
            // looked up again: a hook that claimed it from this one is the
            // resume's new target.
            if let Ok(relocated) = lookup(client, token).await
                && relocated.hook_id != hook.hook_id
                && relocated.claimed_from.is_some()
            {
                redirects += 1;
                lookups_after_redirect = 0;
                target = Some(relocated);
                continue;
            }
        }
        return Err(gone_as_not_found(error));
    }
}

/// Writes a resume's `hook_received` and publishes its run's wake, as the
/// Workflow SDK's `resumeHook` does once it has the hook and the payload.
///
/// On a World that deduplicates resumes the write carries `resume_id`, a
/// new ULID when `None`, and the payload's digest, so a retry of the same
/// resume records its payload once, and a write that fails retryably is
/// sent again. The wake is published after the write, retried after 25 ms
/// and 100 ms when it fails retryably; a wake that still fails fails the
/// resume, although its payload is recorded and the run's next delivery
/// reads it.
pub(crate) async fn deliver(
    client: &Client,
    hook: &Hook,
    payload: Payload,
    resume_id: Option<String>,
) -> Result<(), WorldError> {
    let world = &client.world;
    // A hook that names no version of its run is resumed all the same.
    if hook.resume_context.run_spec_version != 0 {
        crate::runs::supported(hook.resume_context.run_spec_version)?;
    }
    // The World deduplicates resumes when it says so, or attests it on the
    // hook it answered.
    let attested = hook
        .resume_capabilities
        .as_ref()
        .is_some_and(|attested| attested.hook_resume_dedup_version >= 1);
    let dedup = world.capabilities().hook_resume_dedup || attested;
    let (resume_id, resume_payload_digest) = if dedup {
        (
            Some(resume_id.unwrap_or_else(ulid)),
            Some(resume_digest(&payload.0)),
        )
    } else {
        (None, None)
    };
    let create = EventsCreateInput {
        run_id: hook.run_id.clone(),
        event: CreateEventRequest {
            kind: EventKind::HookReceived(HookReceivedData {
                payload: Some(payload),
                workflow_name: hook.resume_context.workflow_name.clone(),
                token: hook.token.clone(),
            }),
            correlation_id: hook.hook_id.0.clone(),
            occurred_at: None,
            consumed_through: None,
            spec_version: SPEC_VERSION,
        },
        options: EventsCreateOptions {
            resume_id,
            resume_payload_digest,
            ..EventsCreateOptions::default()
        },
    };
    crate::step::resumes_hook_of(&hook.run_id);
    let mut attempt = 1;
    loop {
        match world.events().create(create.clone()).await {
            Ok(_) => break,
            Err(error)
                if dedup
                    && attempt < WRITE_ATTEMPTS
                    && retryable(&error)
                    && !is_refusal(&error) =>
            {
                // The same resume converges on one event, so an uncertain
                // write is sent again.
                tokio::time::sleep(Duration::from_millis(100 * attempt as u64)).await;
                attempt += 1;
            }
            Err(error) => return Err(error),
        }
    }
    let context = &hook.resume_context;
    let mut opts = QueueOptions {
        spec_version: Some(context.run_spec_version).filter(|spec| *spec > 0),
        ..QueueOptions::default()
    };
    if world.capabilities().deployment_affinity {
        opts.deployment_id = context.deployment_id.clone();
    }
    // A wake carries no idempotency key, so a delivery that is already
    // ending never absorbs it.
    let wake = QueueInput {
        queue_name: workflow_queue_name(&queue_prefix(), &context.workflow_name),
        message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
            run_id: hook.run_id.clone(),
            run_spec_version: context.run_spec_version,
            ..WorkflowInvokePayload::default()
        })),
        opts,
    };
    let mut delays = WAKE_RETRY_DELAYS.iter();
    loop {
        let error = match world.queue(wake.clone()).await {
            Ok(_) => return Ok(()),
            Err(error) => error,
        };
        match delays.next() {
            Some(delay) if retryable(&error) => {
                tokio::time::sleep(Duration::from_millis(*delay)).await;
            }
            _ => {
                return Err(world_error(
                    WorldErrorCode::Internal,
                    format!(
                        "The hook resume was committed, but its workflow wake could not be published: {}",
                        error.message
                    ),
                ));
            }
        }
    }
}

/// Looks up the hook a resume of `token` reaches. A failed lookup is the
/// resume's failure, recorded in its `hook.resume` span: a hook that is gone
/// fails as `HookNotFoundError`.
pub(crate) async fn target(client: &Client, token: &str) -> Result<Hook, WorldError> {
    match lookup(client, token).await {
        Ok(hook) => Ok(hook),
        Err(error) => {
            let failed = async move { Err(gone_as_not_found(error)) };
            crate::telemetry::hook_resume(token, failed).await
        }
    }
}

/// Looks a hook up by its token.
async fn lookup(client: &Client, token: &str) -> Result<Hook, WorldError> {
    client
        .world
        .hooks()
        .get_by_token(HooksGetByTokenInput {
            token: token.to_owned(),
            ..HooksGetByTokenInput::default()
        })
        .await
}

/// Reports whether a World refused a resume because its hook can no longer
/// be resumed: it is gone, or its run has ended.
fn is_gone(error: &WorldError) -> bool {
    error.code == WorldErrorCode::NotFound
        || matches!(
            error.sentinel.as_str(),
            "hook_not_found" | "hook_not_active" | "run_expired"
        )
}

/// Reports whether a World refused a resume for good: its hook is gone,
/// or another run took its token over.
fn is_refusal(error: &WorldError) -> bool {
    is_gone(error) || error.sentinel == "hook_force_claimed"
}

/// Answers a refusal of a hook that is gone as `HookNotFoundError`, and any
/// other as it is.
fn gone_as_not_found(error: WorldError) -> WorldError {
    if is_gone(&error) {
        hook_not_found()
    } else {
        error
    }
}

/// The error of a resume whose hook is gone.
fn hook_not_found() -> WorldError {
    let mut error = world_error(WorldErrorCode::NotFound, "Hook not found");
    error.sentinel = "hook_not_found".to_owned();
    error.name = Some("HookNotFoundError".to_owned());
    error
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digests_are_hex_sha256() {
        assert_eq!(
            resume_digest(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn public_keys_decode_from_base64() {
        assert_eq!(decode_public_key(""), None);
        assert_eq!(decode_public_key("AAAA"), None);
        assert_eq!(
            decode_public_key(&STANDARD.encode([7u8; 32])),
            Some([7; 32])
        );
    }
}

#[cfg(all(test, feature = "local"))]
mod world_tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use workflow_sdk_rs_core::protocol::entities::{HookForceClaim, HookResumeContext};
    use workflow_sdk_rs_core::protocol::ids::{EventId, HookId};
    use workflow_sdk_rs_core::protocol::time::Timestamp;

    use super::*;
    use crate::worlds::{
        BoxFuture, Event, EventListResponse, EventResult, Events, EventsCreateInput,
        EventsGetInput, EventsListByCorrelationIdInput, EventsListInput, Hook, Hooks,
        HooksGetByTokenInput, HooksGetInput, HooksListInput, PaginatedResponse, Queue, QueueInput,
        QueueResult, Runs, Steps, Storage, Streamer, Streams, World, WorldCapabilities, WorldError,
        WorldErrorCode, unsupported, world_error,
    };

    /// A World that answers hook lookups, event writes and queueings as it
    /// is scripted to, and records the writes and queueings.
    #[derive(Clone, Default)]
    struct Scripted {
        state: Arc<Mutex<Script>>,
    }

    #[derive(Default)]
    struct Script {
        /// The hooks lookups answer, in order; the last one repeats.
        hooks: VecDeque<Hook>,
        /// The failures of the first writes, in order.
        writes: VecDeque<WorldError>,
        /// The failures of the first queueings, in order.
        queues: VecDeque<WorldError>,
        written: Vec<EventsCreateInput>,
        queued: Vec<QueueInput>,
    }

    impl World for Scripted {
        fn capabilities(&self) -> WorldCapabilities {
            WorldCapabilities {
                hook_resume_dedup: true,
                ..WorldCapabilities::default()
            }
        }

        fn spec_version(&self) -> u32 {
            SPEC_VERSION
        }
    }

    impl Queue for Scripted {
        fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
            let mut state = self.state.lock().unwrap();
            state.queued.push(input);
            let result = match state.queues.pop_front() {
                Some(error) => Err(error),
                None => Ok(QueueResult::default()),
            };
            Box::pin(std::future::ready(result))
        }
    }

    impl Storage for Scripted {
        fn runs(&self) -> &dyn Runs {
            unreachable!("resumes read no runs")
        }

        fn steps(&self) -> &dyn Steps {
            unreachable!("resumes read no steps")
        }

        fn events(&self) -> &dyn Events {
            self
        }

        fn hooks(&self) -> &dyn Hooks {
            self
        }
    }

    impl Streamer for Scripted {
        fn streams(&self) -> &dyn Streams {
            unreachable!("resumes use no streams")
        }
    }

    impl Events for Scripted {
        fn create(
            &self,
            input: EventsCreateInput,
        ) -> BoxFuture<'_, Result<EventResult, WorldError>> {
            let mut state = self.state.lock().unwrap();
            state.written.push(input.clone());
            let result = match state.writes.pop_front() {
                Some(error) => Err(error),
                None => Ok(EventResult {
                    event: Some(Event {
                        run_id: input.run_id,
                        event_id: EventId("evnt_1".to_owned()),
                        kind: input.event.kind,
                        correlation_id: input.event.correlation_id,
                        created_at: Timestamp(0),
                        occurred_at: None,
                        resume_id: input.options.resume_id,
                        spec_version: SPEC_VERSION,
                        consumed_through: None,
                    }),
                    events: Vec::new(),
                    has_more: false,
                    cursor: None,
                    run: None,
                    step: None,
                    hook: None,
                    wait: None,
                    step_created: false,
                    allocated: None,
                    max_events: None,
                    lock_handoffs: Vec::new(),
                    lock_tick: None,
                }),
            };
            Box::pin(std::future::ready(result))
        }

        fn get(&self, input: EventsGetInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
            let _ = input;
            unscripted()
        }

        fn list(
            &self,
            input: EventsListInput,
        ) -> BoxFuture<'_, Result<EventListResponse, WorldError>> {
            let _ = input;
            unscripted()
        }

        fn list_by_correlation_id(
            &self,
            input: EventsListByCorrelationIdInput,
        ) -> BoxFuture<'_, Result<PaginatedResponse<Event>, WorldError>> {
            let _ = input;
            unscripted()
        }
    }

    impl Hooks for Scripted {
        fn get(&self, input: HooksGetInput) -> BoxFuture<'_, Result<Hook, WorldError>> {
            let _ = input;
            unscripted()
        }

        fn get_by_token(
            &self,
            input: HooksGetByTokenInput,
        ) -> BoxFuture<'_, Result<Hook, WorldError>> {
            let _ = input;
            let mut state = self.state.lock().unwrap();
            let hook = if state.hooks.len() > 1 {
                state.hooks.pop_front()
            } else {
                state.hooks.front().cloned()
            };
            Box::pin(std::future::ready(
                hook.ok_or_else(|| world_error(WorldErrorCode::NotFound, "no hook")),
            ))
        }

        fn list(
            &self,
            input: HooksListInput,
        ) -> BoxFuture<'_, Result<PaginatedResponse<Hook>, WorldError>> {
            let _ = input;
            unscripted()
        }
    }

    /// The answer of a call the World has no script for.
    fn unscripted<T: Send + 'static>() -> BoxFuture<'static, Result<T, WorldError>> {
        Box::pin(std::future::ready(Err(unsupported("call"))))
    }

    fn hook(run: &str, hook: &str) -> Hook {
        Hook {
            run_id: RunId(run.to_owned()),
            hook_id: HookId(hook.to_owned()),
            token: "token".to_owned(),
            resume_context: HookResumeContext {
                workflow_name: "workflow//w".to_owned(),
                run_spec_version: SPEC_VERSION,
                ..HookResumeContext::default()
            },
            metadata: None,
            is_webhook: false,
            is_system: false,
            token_retention_until: None,
            claimed_from: None,
            resume_capabilities: None,
            spec_version: SPEC_VERSION,
            created_at: Timestamp(0),
        }
    }

    fn sentinel(code: WorldErrorCode, sentinel: &str) -> WorldError {
        let mut error = world_error(code, sentinel);
        error.sentinel = sentinel.to_owned();
        error
    }

    fn scripted(script: Script) -> (Client, Arc<Mutex<Script>>) {
        let world = Scripted {
            state: Arc::new(Mutex::new(script)),
        };
        let state = world.state.clone();
        (Client::new(world), state)
    }

    #[tokio::test]
    async fn resumes_follow_a_force_claimed_token() {
        let mut claimer = hook("wrun_b", "hook_b");
        claimer.claimed_from = Some(HookForceClaim {
            run_id: RunId("wrun_a".to_owned()),
            hook_id: HookId("hook_a".to_owned()),
            workflow_name: String::new(),
            deployment_id: String::new(),
            run_spec_version: None,
        });
        let (client, state) = scripted(Script {
            hooks: [hook("wrun_a", "hook_a"), claimer].into(),
            writes: [sentinel(WorldErrorCode::Conflict, "hook_force_claimed")].into(),
            ..Script::default()
        });
        let reached = resume_text(&client, "token", "true", None).await.unwrap();
        assert_eq!(reached.hook_id.0, "hook_b");
        let state = state.lock().unwrap();
        let runs: Vec<&str> = state.written.iter().map(|w| w.run_id.0.as_str()).collect();
        assert_eq!(runs, ["wrun_a", "wrun_b"]);
        // One logical resume, whichever run it reaches.
        let ids: Vec<_> = state.written.iter().map(|w| &w.options.resume_id).collect();
        assert!(ids[0].is_some());
        assert_eq!(ids[0], ids[1]);
        assert!(state.written[0].options.resume_payload_digest.is_some());
        assert_eq!(state.queued.len(), 1);
    }

    #[tokio::test]
    async fn resumes_whose_hook_moved_on_after_its_run_ended_follow_it() {
        let mut claimer = hook("wrun_b", "hook_b");
        claimer.claimed_from = Some(HookForceClaim {
            run_id: RunId("wrun_a".to_owned()),
            hook_id: HookId("hook_a".to_owned()),
            workflow_name: String::new(),
            deployment_id: String::new(),
            run_spec_version: None,
        });
        let (client, _) = scripted(Script {
            hooks: [hook("wrun_a", "hook_a"), claimer].into(),
            writes: [sentinel(WorldErrorCode::Conflict, "run_expired")].into(),
            ..Script::default()
        });
        let reached = resume_text(&client, "token", "true", None).await.unwrap();
        assert_eq!(reached.hook_id.0, "hook_b");
    }

    #[tokio::test]
    async fn resumes_of_hooks_that_are_gone_fail_as_not_found() {
        let (client, state) = scripted(Script {
            hooks: [hook("wrun_a", "hook_a")].into(),
            writes: [sentinel(WorldErrorCode::NotFound, "hook_not_found")].into(),
            ..Script::default()
        });
        let error = resume_text(&client, "token", "true", None)
            .await
            .unwrap_err();
        assert_eq!(error.name.as_deref(), Some("HookNotFoundError"));
        assert!(state.lock().unwrap().queued.is_empty());

        let (client, _) = scripted(Script::default());
        let error = resume_text(&client, "token", "true", None)
            .await
            .unwrap_err();
        assert_eq!(error.name.as_deref(), Some("HookNotFoundError"));
    }

    #[tokio::test]
    async fn retryable_failures_are_tried_again() {
        let (client, state) = scripted(Script {
            hooks: [hook("wrun_a", "hook_a")].into(),
            writes: [world_error(WorldErrorCode::Internal, "unavailable")].into(),
            queues: [world_error(WorldErrorCode::Internal, "unavailable")].into(),
            ..Script::default()
        });
        resume_text(&client, "token", "true", Some("resume_1".to_owned()))
            .await
            .unwrap();
        let state = state.lock().unwrap();
        assert_eq!(state.written.len(), 2);
        assert_eq!(state.written[0], state.written[1]);
        assert_eq!(
            state.written[0].options.resume_id.as_deref(),
            Some("resume_1")
        );
        assert_eq!(state.queued.len(), 2);
    }

    #[tokio::test]
    async fn a_wake_that_keeps_failing_fails_the_resume() {
        let unavailable = || world_error(WorldErrorCode::Internal, "unavailable");
        let (client, state) = scripted(Script {
            hooks: [hook("wrun_a", "hook_a")].into(),
            queues: [unavailable(), unavailable(), unavailable()].into(),
            ..Script::default()
        });
        let error = resume_text(&client, "token", "true", None)
            .await
            .unwrap_err();
        assert!(error.message.contains("committed"), "{error:?}");
        assert_eq!(state.lock().unwrap().queued.len(), 3);
    }
}
