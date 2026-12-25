//! The core's pure functions: what every host needs outside a delivery and
//! must compute exactly as the Workflow SDK does, so no host keeps a copy.
//!
//! A host sends a [`PureCall`] and gets its [`PureReply`] at once. Each
//! answer depends only on the call: what is random in it, such as the nonce
//! of an encrypted payload, comes from the call's `entropy`.

use serde::{Deserialize, Serialize};

use crate::ids::RunId;
use crate::payload::{EncodedValue, Payload};
use crate::queue::QueuePayload;

/// A pure function of the core.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum PureCall {
    /// How a World's queue routes a message, answered with
    /// [`PureReply::Route`].
    Route {
        /// The message.
        message: QueuePayload,
        /// The spec version its queue options carry.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        spec_version: Option<u32>,
    },
    /// The name of a run's user stream, as the Workflow SDK's
    /// `getWorkflowStreamId` names it, answered with [`PureReply::Name`].
    StreamName {
        /// The run.
        run_id: RunId,
        /// The stream's namespace; none for the run's default stream.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        namespace: Option<String>,
    },
    /// One frame of an object stream, answered with [`PureReply::Bytes`]:
    /// a big-endian `u32` length, then the value's payload, never
    /// compressed, encrypted with the run's key or sealed to its public key
    /// when asked.
    WriteFrame {
        /// The value.
        value: EncodedValue,
        /// How to protect it.
        #[serde(default)]
        protection: Protection,
        /// 32 random bytes, which seed the frame's nonce and ephemeral key.
        entropy: Payload,
    },
    /// The values of the whole frames at the start of a stream's bytes,
    /// answered with [`PureReply::Frames`].
    ReadFrames {
        /// The bytes: chunks as the stream stored them, joined, after the
        /// frames read before.
        bytes: Payload,
        /// The run's key, for encrypted or sealed frames.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_key: Option<Payload>,
    },
    /// A run's 32-byte key derived from a 32-byte key, such as a
    /// deployment's or a World's root key: HKDF-SHA256 with 32 zero bytes
    /// as salt and `<scope>|<runId>` as info. Answered with
    /// [`PureReply::Bytes`].
    DeriveRunKey {
        /// The key.
        key: Payload,
        /// The scope: a Vercel project ID, or `workflow-postgres`.
        scope: String,
        /// The run.
        run_id: RunId,
    },
    /// The X25519 public key a run's key derives, which payloads written
    /// into the run from outside it are sealed to. Answered with
    /// [`PureReply::Bytes`].
    PublicKey {
        /// The run's key.
        run_key: Payload,
    },
    /// A value wrapped in the payload envelope for a run, answered with
    /// [`PureReply::Bytes`]. The core chooses its compression as the
    /// Workflow SDK does: none before spec version 5 or below 1 KiB,
    /// otherwise `codec` when that saves at least 5%.
    Wrap {
        /// The value.
        value: EncodedValue,
        /// The spec version of the run the payload is written into; the
        /// core's when unset.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        spec_version: Option<u32>,
        /// The codec the host's environment chooses.
        #[serde(default)]
        codec: Codec,
        /// How to protect it.
        #[serde(default)]
        protection: Protection,
        /// 32 random bytes, which seed the payload's nonce and ephemeral
        /// key.
        entropy: Payload,
        /// For a payload written into another run, what that run's
        /// execution context records of its runtime: the payload uses only
        /// the formats the run reads, as the Workflow SDK's writers detect
        /// them, so it is compressed only with a codec the run decodes and
        /// encrypted with the run's key only when the run reads that.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reader: Option<PayloadReader>,
    },
    /// The value a payload holds, answered with [`PureReply::Value`].
    Open {
        /// The payload.
        payload: Payload,
        /// The run's key, for an encrypted or sealed payload.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_key: Option<Payload>,
    },
}

/// What a run's execution context records of the runtime that reads its
/// payloads.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct PayloadReader {
    /// Its `workflowCoreVersion`; empty when it records none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workflow_core_version: String,
    /// Its `nodeVersion`; empty when it records none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub node_version: String,
}

/// How a payload or frame is protected.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Protection {
    /// Not encrypted.
    #[default]
    None,
    /// Encrypted with the run's key, behind `encr`.
    Run {
        /// The run's 32-byte key.
        run_key: Payload,
    },
    /// Sealed to the run's public key, behind `encp`.
    Sealed {
        /// The run's 32-byte X25519 public key.
        public_key: Payload,
    },
}

/// The codec payloads are compressed with, as the host's environment
/// chooses it: `zstd` unless `WORKFLOW_COMPRESSION_CODEC=gzip` chooses gzip
/// or `WORKFLOW_DISABLE_COMPRESSION=1` turns compression off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum Codec {
    /// zstd.
    #[default]
    Zstd,
    /// gzip.
    Gzip,
    /// No compression.
    None,
}

/// The answer to a [`PureCall`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum PureReply {
    /// How a queue routes a message.
    Route {
        /// The gate the message takes, which lets one delivery of it run
        /// at a time: a run's orchestrator message takes its run's ID, a
        /// lock tick `lock-tick:` and its ID. None for a step's message, an
        /// intermediate hop of a wait's timer and a health check, which run
        /// beside any other.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gate_key: Option<String>,
        /// The concurrency key a queue that runs one message per key at a
        /// time gives the message, as the Workflow SDK's Vercel World keys
        /// it: a lock tick's gate, and a run's orchestrator message's only
        /// for a run with one orchestrator at a time, of spec version 9 or
        /// later by its own or its options'.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        concurrency_key: Option<String>,
        /// The spec version of the run the message belongs to, as
        /// `@workflow/world`'s `messageRunSpecVersion` reads it: its
        /// `runInput`'s, else its `runContext`'s, else its
        /// `runSpecVersion`. A World's lease on the run's deliveries
        /// records it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        spec_version: Option<u32>,
        /// An orchestrator message waiting behind its run's delivery may be
        /// coalesced into it: it carries nothing the run's log does not
        /// hold.
        coalescible: bool,
    },
    /// A name.
    Name {
        /// The name.
        name: String,
    },
    /// Bytes: a frame, a key or a payload.
    Bytes {
        /// The bytes.
        bytes: Payload,
    },
    /// A value.
    Value {
        /// The value.
        value: EncodedValue,
    },
    /// The values of whole frames, in order, and the bytes after them,
    /// which start a frame a later chunk ends.
    Frames {
        /// The values.
        values: Vec<EncodedValue>,
        /// The bytes after the last whole frame.
        rest: Payload,
    },
}
