//! Run attributes the workflow sets.
//!
//! A `SetAttributes` command is checked as the Workflow SDK checks
//! `setAttributes()`, draws the ID `attr_<ULID>`, and is matched against the
//! log's `attr_set` of that ID. A new one is written in-band with the pass's
//! other declarations; the workflow's call resolves with a
//! [`Job::AttributesSet`] when the replay reaches the recorded `attr_set`.
//! Step code's writes are [`step_write`]s, which the workflow never
//! replays.

use super::OrchestratorDelivery;
use super::hooks::rejected;
use crate::affinity::run_write_spec_version;
use crate::protocol::entities::{AttributeChange, AttributeWriter, Run};
use crate::protocol::event::JsonValue;
use crate::protocol::event::{AttrSetData, Event, EventKind, NewEvent};
use crate::protocol::worker::{CommandReply, ErrorClass, Job, StepInvocation};
use crate::protocol::world::{EventsCreateInput, EventsCreateOptions, WorldCall};

/// The longest attribute key, in UTF-16 code units.
pub const ATTRIBUTE_KEY_MAX_LENGTH: usize = 256;
/// The longest attribute value, in UTF-8 bytes.
pub const ATTRIBUTE_VALUE_MAX_BYTES: usize = 256;
/// The most attributes a run may hold.
pub const ATTRIBUTE_MAX_PER_RUN: usize = 64;
/// The largest `attr_set` data, in UTF-8 JSON bytes.
pub const ATTRIBUTE_EVENT_DATA_MAX_BYTES: usize = 8192;
/// The prefix of the keys reserved for framework code.
const RESERVED_PREFIX: char = '$';

impl OrchestratorDelivery {
    /// Answers a `SetAttributes` command.
    pub(super) fn set_attributes(
        &mut self,
        changes: Vec<AttributeChange>,
        allow_reserved_attributes: bool,
    ) -> Result<CommandReply, String> {
        if let Err(refusal) = check_changes_coded(&changes, allow_reserved_attributes) {
            return Ok(invalid(refusal));
        }
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        let ulid = pass.seed.ulid().map_err(|error| error.to_string())?;
        let id = format!("attr_{ulid}");
        pass.reached.insert(ulid.clone());
        let data = AttrSetData {
            changes,
            writer: AttributeWriter {
                kind: "workflow".into(),
                ..Default::default()
            },
            allow_reserved_attributes,
        };
        let recorded = self.log.declarations.get(&ulid).copied();
        if let Err((message, bytes)) = check_size(&data) {
            // A write the log already holds stands, as the SDK keeps old
            // histories replaying.
            if recorded.is_none() {
                return Ok(too_large(message, bytes));
            }
        }
        let Some(index) = recorded else {
            let pass = self
                .pass
                .as_mut()
                .expect("a replaying orchestrator has a pass");
            pass.attributes.push((id.clone(), data));
            return Ok(CommandReply::AttributesScheduled { attributes_id: id });
        };
        let event = &self.log.events[index];
        let matches = event.correlation_id == id
            && matches!(&event.kind, EventKind::AttrSet(set)
                if set.changes == data.changes
                    && set.allow_reserved_attributes == data.allow_reserved_attributes);
        if !matches {
            let message = format!("Replay divergence: Unexpected attribute event for {id}");
            return Ok(self.diverge(index, message));
        }
        Ok(CommandReply::AttributesScheduled { attributes_id: id })
    }
}

/// Answers a `SetAttributes` step code sent while its attempt runs, as the
/// Workflow SDK's `setAttributes()` does in a step: checked without the
/// run's existing keys, and written out-of-band with the attempt as its
/// writer and no correlation ID. The host makes the write.
pub(crate) fn step_write(
    run: &Run,
    invocation: &StepInvocation,
    changes: Vec<AttributeChange>,
    allow_reserved_attributes: bool,
) -> CommandReply {
    if let Err(refusal) = check_changes_coded(&changes, allow_reserved_attributes) {
        return invalid(refusal);
    }
    let data = AttrSetData {
        changes,
        writer: AttributeWriter {
            kind: "step".into(),
            step_id: Some(invocation.step_id.clone()),
            attempt: Some(invocation.attempt),
        },
        allow_reserved_attributes,
    };
    if let Err((message, bytes)) = check_size(&data) {
        return too_large(message, bytes);
    }
    CommandReply::Call {
        call: Box::new(WorldCall::EventsCreate(Box::new(EventsCreateInput {
            run_id: run.run_id.clone(),
            event: NewEvent {
                kind: EventKind::AttrSet(data),
                correlation_id: String::new(),
                occurred_at: None,
                consumed_through: None,
                spec_version: run_write_spec_version(run),
            },
            options: EventsCreateOptions::default(),
        }))),
    }
}

/// Reports whether an event is an attribute write of the workflow's, which
/// the workflow declares and replays.
pub(super) fn workflow_write(event: &Event) -> bool {
    matches!(&event.kind, EventKind::AttrSet(data) if data.writer.kind == "workflow")
}

/// The job of a workflow's recorded attribute write.
pub(super) fn attributes_job(event: &Event) -> Job {
    Job::AttributesSet {
        attributes_id: event.correlation_id.clone(),
    }
}

/// Checks changes as the Workflow SDK's `validateAttributeChanges` does,
/// and returns its message when it refuses them.
pub fn check_changes(changes: &[AttributeChange], allow_reserved: bool) -> Result<(), String> {
    check_changes_coded(changes, allow_reserved).map_err(|(_, message, _)| message)
}

/// A refused attribute change: the check's code, the SDK's message and the
/// values it names.
type Refusal = (&'static str, String, Vec<(&'static str, JsonValue)>);

/// Checks changes as [`check_changes`], with the code and values of the
/// check that refused them: `attribute_key_reserved` for a reserved key,
/// with the key and the prefix, and `attributes_invalid` otherwise.
fn check_changes_coded(changes: &[AttributeChange], allow_reserved: bool) -> Result<(), Refusal> {
    let invalid = |message: String| ("attributes_invalid", message, Vec::new());
    for change in changes {
        let units: Vec<u16> = change.key.encode_utf16().collect();
        if units.is_empty() {
            return Err(invalid("Attribute key must not be empty".into()));
        }
        if units.len() > ATTRIBUTE_KEY_MAX_LENGTH {
            return Err(invalid(format!(
                "Attribute key length {} exceeds limit {ATTRIBUTE_KEY_MAX_LENGTH}: {}…",
                units.len(),
                json_string(&units[..32])
            )));
        }
        if !allow_reserved && change.key.starts_with(RESERVED_PREFIX) {
            return Err((
                "attribute_key_reserved",
                format!(
                    "Attribute key {} starts with reserved prefix \"{RESERVED_PREFIX}\" — that namespace is reserved for framework/library code. Set {{ allowReservedAttributes: true }} only if your caller is framework-level.",
                    json_string(&units)
                ),
                vec![
                    ("key", change.key.clone().into()),
                    ("prefix", RESERVED_PREFIX.to_string().into()),
                ],
            ));
        }
        if let Some(value) = &change.value
            && value.len() > ATTRIBUTE_VALUE_MAX_BYTES
        {
            return Err(invalid(format!(
                "Attribute value byte length {} exceeds limit {ATTRIBUTE_VALUE_MAX_BYTES}",
                value.len()
            )));
        }
    }
    let mut seen = std::collections::HashSet::new();
    let mut count = 0;
    for change in changes {
        if !seen.insert(change.key.as_str()) {
            return Err(invalid(format!(
                "Attribute key {} appears more than once in the same batch",
                json_string(&change.key.encode_utf16().collect::<Vec<_>>())
            )));
        }
        if change.value.is_some() {
            count += 1;
        }
    }
    if count > ATTRIBUTE_MAX_PER_RUN {
        return Err(invalid(format!(
            "Run attribute count would exceed limit {ATTRIBUTE_MAX_PER_RUN} (post-merge {count})"
        )));
    }
    Ok(())
}

/// Checks an `attr_set`'s size as the Workflow SDK's
/// `validateAttributeEventDataSize` does: past it, its message and the
/// data's size in bytes.
fn check_size(data: &AttrSetData) -> Result<(), (String, usize)> {
    let bytes = serde_json::to_vec(data)
        .expect("attribute data serializes")
        .len();
    if bytes > ATTRIBUTE_EVENT_DATA_MAX_BYTES {
        return Err((
            format!(
                "Attribute eventData exceeds limit {ATTRIBUTE_EVENT_DATA_MAX_BYTES} UTF-8 JSON bytes (received {bytes} bytes). Split the changes into smaller setAttributes() calls."
            ),
            bytes,
        ));
    }
    Ok(())
}

/// Writes UTF-16 code units as JavaScript's `JSON.stringify` writes a
/// string, lone surrogates included.
fn json_string(units: &[u16]) -> String {
    let mut out = String::from("\"");
    for unit in char::decode_utf16(units.iter().copied()) {
        match unit {
            Ok('"') => out.push_str("\\\""),
            Ok('\\') => out.push_str("\\\\"),
            Ok('\u{8}') => out.push_str("\\b"),
            Ok('\u{c}') => out.push_str("\\f"),
            Ok('\n') => out.push_str("\\n"),
            Ok('\r') => out.push_str("\\r"),
            Ok('\t') => out.push_str("\\t"),
            Ok(c) if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            Ok(c) => out.push(c),
            Err(lone) => out.push_str(&format!("\\u{:04x}", lone.unpaired_surrogate())),
        }
    }
    out.push('"');
    out
}

/// The rejection of an attribute change the SDK's validation refuses.
fn invalid((code, message, fields): Refusal) -> CommandReply {
    rejected(ErrorClass::FatalError, code, message, fields)
}

/// The rejection of an attribute write of `bytes` bytes, past the size the
/// SDK allows.
fn too_large(message: String, bytes: usize) -> CommandReply {
    rejected(
        ErrorClass::FatalError,
        "attributes_too_large",
        message,
        vec![
            ("bytes", bytes.into()),
            ("max", ATTRIBUTE_EVENT_DATA_MAX_BYTES.into()),
        ],
    )
}
