//! The core's pure functions, which every host calls rather than keeping a
//! copy: see [`crate::protocol::pure`].

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hkdf::Hkdf;
use sha2::Sha256;

use crate::envelope::{self, Compression, Encryption, Entropy, RunKeys};
use crate::formats;
use crate::health;
use crate::protocol::SPEC_VERSION;
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::pure::{Codec, Protection, PureCall, PureReply};
use crate::protocol::queue::{QueuePayload, WorkflowInvokePayload};

/// The spec version from which payloads are compressed.
const SPEC_VERSION_COMPRESSION: u32 = 5;
/// The spec version from which a run has one orchestrator at a time.
const SPEC_VERSION_SINGLE_ORCHESTRATOR: u32 = 9;
/// The length prefix of a stream frame.
const FRAME_PREFIX: usize = 4;

/// Answers a pure call, or says why it cannot.
pub fn call(call: PureCall) -> Result<PureReply, String> {
    match call {
        PureCall::Route {
            message,
            spec_version,
        } => {
            let route = route(&message, spec_version);
            Ok(PureReply::Route {
                gate_key: route.gate_key,
                concurrency_key: route.concurrency_key,
                spec_version: route.spec_version,
                coalescible: route.coalescible,
            })
        }
        PureCall::StreamName { run_id, namespace } => Ok(PureReply::Name {
            name: stream_name(&run_id.0, namespace.as_deref().unwrap_or_default()),
        }),
        PureCall::WriteFrame {
            value,
            protection,
            entropy,
        } => {
            let payload = wrap(&value, Compression::None, &protection, &entropy)?;
            let mut frame = Vec::with_capacity(FRAME_PREFIX + payload.len());
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend_from_slice(&payload);
            Ok(PureReply::Bytes {
                bytes: frame.into(),
            })
        }
        PureCall::ReadFrames { bytes, run_key } => {
            let keys = run_keys(run_key.as_ref())?;
            let (values, rest) = read_frames(bytes.as_bytes(), keys.as_ref())?;
            Ok(PureReply::Frames {
                values,
                rest: rest.to_vec().into(),
            })
        }
        PureCall::DeriveRunKey { key, scope, run_id } => {
            let key = key_of(&key, "key")?;
            Ok(PureReply::Bytes {
                bytes: derive_run_key(&key, &scope, &run_id.0).to_vec().into(),
            })
        }
        PureCall::PublicKey { run_key } => {
            let key = key_of(&run_key, "run key")?;
            Ok(PureReply::Bytes {
                bytes: RunKeys::new(&key).public_key().to_vec().into(),
            })
        }
        PureCall::Wrap {
            value,
            spec_version,
            codec,
            protection,
            entropy,
            reader,
        } => {
            let spec_version = spec_version.unwrap_or(SPEC_VERSION);
            let (compression, protection) = match reader {
                None => (compression(spec_version, codec), protection),
                Some(reader) => {
                    let formats =
                        formats::run_formats(&reader.workflow_core_version, &reader.node_version);
                    let protection = match protection {
                        Protection::Run { .. } if !formats.encrypted => Protection::None,
                        protection => protection,
                    };
                    (
                        formats::compression_for(spec_version, formats, codec),
                        protection,
                    )
                }
            };
            Ok(PureReply::Bytes {
                bytes: wrap(&value, compression, &protection, &entropy)?.into(),
            })
        }
        PureCall::WithHealthCheck {
            method,
            url,
            spec_version,
            node_version,
        } => Ok(PureReply::Response {
            response: health::with_health_check(&method, &url, spec_version, &node_version),
        }),
        PureCall::HealthCheck {
            correlation_id,
            probe_run_id,
            namespace,
            deployment_id,
        } => {
            let probe = health::health_check(
                &correlation_id,
                probe_run_id.as_deref(),
                namespace.as_deref(),
                &deployment_id,
            )?;
            Ok(PureReply::Probe {
                queue: probe.queue,
                run_id: probe.run_id,
                stream_name: probe.stream_name,
            })
        }
        PureCall::ParseHealthCheckResponse { chunks } => Ok(PureReply::HealthCheckResult {
            result: health::parse_health_check_response(&chunks),
        }),
        PureCall::Open { payload, run_key } => {
            let keys = run_keys(run_key.as_ref())?;
            let value = envelope::open_value(payload.as_bytes(), keys.as_ref())
                .map_err(|error| error.to_string())?;
            Ok(PureReply::Value {
                value: EncodedValue::from(value),
            })
        }
    }
}

/// How a World's queue routes a message: see [`PureReply::Route`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Route {
    /// The gate the message takes.
    pub gate_key: Option<String>,
    /// The concurrency key a queue that runs one message per key gives it.
    pub concurrency_key: Option<String>,
    /// The spec version of the run the message belongs to.
    pub spec_version: Option<u32>,
    /// An orchestrator message waiting behind its run's delivery may be
    /// coalesced into it.
    pub coalescible: bool,
}

/// How a World's queue routes a message whose options carry
/// `opts_spec_version`.
pub fn route(message: &QueuePayload, opts_spec_version: Option<u32>) -> Route {
    let (gate_key, spec_version, single) = match message {
        QueuePayload::LockTick(tick) => (Some(format!("lock-tick:{}", tick.id)), None, true),
        QueuePayload::Invoke(invoke) => {
            let intermediate = invoke
                .wait_continuation
                .as_ref()
                .is_some_and(|wait| wait.resume_at_ms.is_some());
            let spec_version = run_spec_version(invoke);
            let single = spec_version
                .unwrap_or_default()
                .max(opts_spec_version.unwrap_or_default())
                >= SPEC_VERSION_SINGLE_ORCHESTRATOR;
            let gate = (invoke.step_id.is_none() && !intermediate).then(|| invoke.run_id.0.clone());
            (gate, spec_version, single)
        }
        QueuePayload::HealthCheck(_) => (None, None, false),
    };
    let coalescible = match message {
        QueuePayload::Invoke(invoke) => {
            gate_key.is_some()
                && invoke.run_input.is_none()
                && invoke.hook_input.is_none()
                && invoke.complete_waits.is_empty()
                && !invoke.recovery
        }
        _ => false,
    };
    Route {
        concurrency_key: gate_key.clone().filter(|_| single),
        gate_key,
        spec_version,
        coalescible,
    }
}

/// The spec version of the run a message belongs to, as `@workflow/world`'s
/// `messageRunSpecVersion` reads it: its `runInput`'s, else its
/// `runContext`'s, else its `runSpecVersion`.
pub fn run_spec_version(message: &WorkflowInvokePayload) -> Option<u32> {
    message
        .run_input
        .as_ref()
        .map(|input| input.spec_version)
        .or_else(|| message.run_context.as_ref().map(|c| c.spec_version))
        .or((message.run_spec_version > 0).then_some(message.run_spec_version))
}

/// The prefix of a run's user streams: its ID with `strm_` for `wrun_`, then
/// `_user`.
pub fn stream_prefix(run_id: &str) -> String {
    format!("{}_user", run_id.replacen("wrun_", "strm_", 1))
}

/// The stored name of a run's user stream, as the Workflow SDK's
/// `getWorkflowStreamId` names it: the run's prefix, then for a named
/// stream `_` and the name in unpadded URL-safe base64.
pub fn stream_name(run_id: &str, namespace: &str) -> String {
    let prefix = stream_prefix(run_id);
    if namespace.is_empty() {
        prefix
    } else {
        format!("{prefix}_{}", URL_SAFE_NO_PAD.encode(namespace))
    }
}

/// A run's key: HKDF-SHA256 of `key`, with 32 zero bytes as salt and
/// `<scope>|<runId>` as info.
pub fn derive_run_key(key: &[u8; 32], scope: &str, run_id: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    Hkdf::<Sha256>::new(Some(&[0u8; 32]), key)
        .expand(format!("{scope}|{run_id}").as_bytes(), &mut out)
        .expect("32 bytes is a valid HKDF-SHA256 length");
    out
}

/// The compression of a payload written into a run of `spec_version`
/// under `codec`.
pub fn compression(spec_version: u32, codec: Codec) -> Compression {
    match codec {
        _ if spec_version < SPEC_VERSION_COMPRESSION => Compression::None,
        Codec::Zstd => Compression::Zstd,
        Codec::Gzip => Compression::Gzip,
        Codec::None => Compression::None,
    }
}

/// Reads the whole frames at the start of `bytes`, returning their values
/// and the bytes after them.
pub fn read_frames<'a>(
    mut bytes: &'a [u8],
    keys: Option<&RunKeys>,
) -> Result<(Vec<EncodedValue>, &'a [u8]), String> {
    let mut values = Vec::new();
    while let Some((length, rest)) = bytes.split_first_chunk::<FRAME_PREFIX>() {
        let length = u32::from_be_bytes(*length) as usize;
        if rest.len() < length {
            break;
        }
        let (payload, rest) = rest.split_at(length);
        let value = envelope::open_value(payload, keys).map_err(|error| error.to_string())?;
        values.push(EncodedValue::from(value));
        bytes = rest;
    }
    Ok((values, bytes))
}

fn wrap(
    value: &EncodedValue,
    compression: Compression,
    protection: &Protection,
    entropy: &Payload,
) -> Result<Vec<u8>, String> {
    let text = value
        .devalue()
        .ok_or_else(|| "a value lacks its devl prefix".to_owned())?;
    let seed: [u8; 32] = entropy
        .as_bytes()
        .try_into()
        .map_err(|_| format!("entropy is {} bytes, not 32", entropy.as_bytes().len()))?;
    let mut entropy = Entropy::new(seed);
    let keys;
    let public_key;
    let encryption = match protection {
        Protection::None => Encryption::None,
        Protection::Run { run_key } => {
            keys = RunKeys::new(&key_of(run_key, "run key")?);
            Encryption::Run(&keys)
        }
        Protection::Sealed { public_key: key } => {
            public_key = key_of(key, "public key")?;
            Encryption::Sealed(&public_key)
        }
    };
    Ok(envelope::wrap(text, compression, encryption, &mut entropy))
}

fn run_keys(run_key: Option<&Payload>) -> Result<Option<RunKeys>, String> {
    run_key
        .map(|key| key_of(key, "run key").map(|key| RunKeys::new(&key)))
        .transpose()
}

fn key_of(key: &Payload, what: &str) -> Result<[u8; 32], String> {
    key.as_bytes()
        .try_into()
        .map_err(|_| format!("the {what} is {} bytes, not 32", key.as_bytes().len()))
}
