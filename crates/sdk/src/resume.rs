//! Hook resumes, as the Workflow SDK's `resumeHook` makes them: the payload
//! sealed to the run's public key, its `hook_received` written durably with
//! a resume ID and payload digest on a World that deduplicates resumes, the
//! run's wake published after the write, and a token another run took over
//! while the resume was in flight followed to its new owner.

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use sha2::{Digest, Sha256};
use workflow_native_core::envelope::{Compression, Encryption, RunKeys};
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::event::{EventKind, HookReceivedData, NewEvent};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_native_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, WorldError, WorldErrorCode,
};
use workflow_native_core::protocol::{SPEC_VERSION, SPEC_VERSION_LEGACY};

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
/// retryably is sent in all, 100 ms more apart each time, as go-workflow
/// sends it.
const WRITE_ATTEMPTS: u32 = 3;

/// The delays before a wake that failed retryably is published again, as
/// the Workflow SDK's `HOOK_WAKE_RETRY_DELAYS_MS` spaces them.
const WAKE_RETRY_DELAYS: [u64; 2] = [25, 100];

/// The spec version from which a run decodes compressed payloads.
const SPEC_VERSION_COMPRESSION: u32 = 5;

/// The key a payload written into a run is encrypted with: sealed to the
/// run's public key, or, for a run that publishes none, its own key.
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
    /// `public_key`, in base64, as the Workflow SDK and go-workflow choose
    /// it: sealed to the public key, which needs no read of the run's key,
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
                Err(error) if is_gone(&error) => return Err(hook_not_found(token)),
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
        let compression = if hook.resume_context.run_spec_version >= SPEC_VERSION_COMPRESSION {
            Compression::Zstd
        } else {
            Compression::None
        };
        let payload = wrap_compressed(text, compression, key.encryption());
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
                        "Hook token \"{token}\" changed owner {redirects} times while this resume was in flight; nothing was delivered — retry the resume"
                    ),
                ));
            }
            return Err(gone_as_not_found(error, token));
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
        return Err(gone_as_not_found(error, token));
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
    let legacy = hook.spec_version <= SPEC_VERSION_LEGACY;
    let dedup = world.capabilities().hook_resume_dedup && !legacy;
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
        event: NewEvent {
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
    let mut attempt = 1;
    loop {
        match world.events().create(create.clone()).await {
            Ok(_) => break,
            Err(error) if dedup && attempt < WRITE_ATTEMPTS && retryable(&error) => {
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

/// Answers a refusal of a hook that is gone as `HookNotFoundError`, and any
/// other as it is.
fn gone_as_not_found(error: WorldError, token: &str) -> WorldError {
    if is_gone(&error) {
        hook_not_found(token)
    } else {
        error
    }
}

/// The error of a resume whose hook is gone.
fn hook_not_found(token: &str) -> WorldError {
    let mut error = world_error(
        WorldErrorCode::NotFound,
        format!("Hook not found for token \"{token}\""),
    );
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
