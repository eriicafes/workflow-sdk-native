//! State references: values passed between steps stored as references to
//! versions the run's log already holds, as the Workflow SDK stores frozen
//! values (`serialization/state-refs.ts`).
//!
//! A step's output and a step input's arguments may hold tracked values:
//! plain objects and arrays holding only primitives, `Date`s, `Map`s,
//! `Set`s, byte views, `ArrayBuffer`s and more such values, that are deeply
//! frozen. A JavaScript workflow freezes a value with `Object.freeze` or
//! immer; an SDK in another language marks it with devalue's [`FROZEN_TAG`]
//! type, which the core removes before it writes the payload. A tracked value
//! is written as one of three records under devalue's `StateRefV1` tag: a
//! `ref` to a version this context knows, a `patch` holding only its
//! changes from the known version it was made from, or a `full` copy. A
//! version's log is the chain of versions built on each other; a value is
//! written whole again once its changes since the last whole copy pass
//! [`SNAPSHOT_MIN_BYTES`] and half its size, or after
//! [`SNAPSHOT_MAX_RECORDS`] changes. Long strings a change holds that a hook
//! payload or the run's input already holds are written as references to
//! them, under `StateSrcV1`.
//!
//! Readers rebuild values from the run's own log: a [`StateContext`]
//! registers the versions of the step outputs it reads, and the strings of
//! the hook payloads and run input it is given ([`StateContext::add_source`]).
//! Hosts never see a record: the core hands them the values rebuilt.
//!
//! The Workflow SDK tells which version a frozen value is, and what a new
//! one was made from, by object identity. The core keeps the identity the
//! payloads express (`value.rs`): an object devalue writes at one index is
//! one object wherever it recurs, and a value rebuilt from a record is the
//! same object each time it is read, as the SDK's revived values are. A
//! host that carries identity across payloads asks for it
//! ([`StateContext::set_marks_identity`]): each object of a rebuilt value is
//! then handed to it marked `["Frozen", index, token]`, and the host marks
//! the object with the same token when it writes it again, so the core
//! knows it for the object it rebuilt. A token is only taken for an object
//! holding the same data, so a host's copy changed since is a new object.
//! Objects that are not the same are compared by their data where the SDK
//! compares them so (`sameState`): a value equal to its base is a
//! reference to it.

mod aliases;
mod ops;
mod text;
mod value;

use crate::ordered::sort_by_number;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use aliases::PayloadAliases;
use ops::{Key, StateOp, apply, diff, key_of, ops_bytes};
use text::{Item, Items, Part, Primitive, Str, parse_items, utf16, utf16_eq, write_string};
use value::{Arena, Id, Json, Leaf, Value};

/// The devalue tag of a state record.
pub const STATE_REF_REDUCER: &str = "StateRefV1";
/// The devalue tag of a reference to a source string.
pub const STATE_SOURCE_REDUCER: &str = "StateSrcV1";
/// The field set on a step input whose workflow reads state records, so the
/// step may write them in its output.
pub const STATE_REFS_FIELD: &str = "stateRefs";
/// A value is written whole again once its changes since the last whole
/// copy pass this many bytes and half its size.
pub const SNAPSHOT_MIN_BYTES: u64 = 64 * 1024;
/// A value is written whole again after this many changes.
pub const SNAPSHOT_MAX_RECORDS: u64 = 1_000;
/// Shorter strings are not worth a reference to a source.
pub const SOURCE_STRING_MIN: usize = 128;
/// How many source strings one context indexes for writing references.
pub const MAX_SOURCE_STRINGS: usize = 10_000;
/// How many recent step-input versions a new value is compared with by
/// value.
pub const MAX_RECENT_INPUTS: usize = 4;
const MAX_ID: usize = 256;
const MAX_PATH: usize = 64;
/// The deepest a payload's values may nest for the core to rewrite it.
const MAX_GRAPH_DEPTH: usize = 1_000;

/// The id a reader registers a payload's strings under: `run` for the run's
/// input, `hook:<eventId>` for a hook payload.
pub fn state_source_id(hook_event: Option<&str>) -> String {
    match hook_event {
        None => "run".into(),
        Some(event_id) => format!("hook:{event_id}"),
    }
}

/// Whether a step input is a plain argument list, as the Rust SDK writes
/// one, rather than the Workflow SDK's invocation `{ args, ... }`. Only the
/// core reads such an input's step's output, so the output may hold
/// records as a marked input's may.
fn is_argument_list(text: &[u8]) -> bool {
    item_spans(text)
        .and_then(|spans| spans.first().map(|&(start, end)| &text[start..end]))
        .is_some_and(|root| root.starts_with(b"[") && !root.starts_with(b"[\""))
}

/// Whether a step input carries [`STATE_REFS_FIELD`]: the workflow that
/// wrote it reads state records, so the step may write them in its output.
pub fn is_marked(text: &[u8]) -> bool {
    if !contains(text, STATE_REFS_FIELD.as_bytes()) {
        return false;
    }
    match Outline::of(text) {
        Some(outline) => outline.marker().is_some(),
        None => parse_items(text).is_ok_and(|items| marked(&items)),
    }
}

/// Why a payload's state could not be read or written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StateError {
    /// A record refers to a version, base or source this context has not
    /// seen: the log it was rebuilt from is missing what the writer saw.
    Missing(String),
    /// The payload or a record in it is not valid.
    Invalid(String),
}

impl StateError {
    pub(crate) fn invalid(message: &str) -> Self {
        StateError::Invalid(message.into())
    }
}

impl fmt::Display for StateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StateError::Missing(message) | StateError::Invalid(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for StateError {}

/// The devalue type an SDK wraps a value in to mark it frozen, as a
/// JavaScript workflow freezes one: `["Frozen", index]`, or
/// `["Frozen", index, token]` for an object the core handed the host with
/// that token. The core tracks the value and everything it holds, and
/// writes the payload without the type.
pub const FROZEN_TAG: &str = crate::protocol::worker::FROZEN_TAG;

/// What a payload being written is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Write {
    /// A step's input, written by the workflow. Its versions are written
    /// but not remembered: no reader reads step inputs back. An input
    /// `{ args, closureVars?, thisVal? }` gets [`STATE_REFS_FIELD`].
    StepInput,
    /// A step's output, whose versions the context remembers.
    StepOutput,
}

/// What a step's output is written with: what its context was when it read
/// its input ([`StateContext::read_step_input`]).
#[derive(Clone, Debug, Default)]
pub struct StepState {
    recent_inputs: Vec<String>,
    writes_records: bool,
    writes_source_refs: bool,
}

/// Numbers each context, so a token one context handed out is never taken
/// for an object of another.
static CONTEXTS: AtomicU64 = AtomicU64::new(0);

/// One invocation's view of the tracked values and sources in a run's log.
pub struct StateContext {
    arena: Arena,
    /// This context's number, which its tokens start with.
    serial: u64,
    /// Whether values read are handed to the host with their objects'
    /// tokens.
    marks_identity: bool,
    /// The context's layers: the first is its own, and each later one a
    /// step's ([`StateContext::write_step_output`]), which sees those before it.
    layers: Vec<Layer>,
    /// How many versions were registered, across the layers.
    registrations: u64,
    /// Each source's strings by path, as they were registered.
    sources: HashMap<String, Arc<SourceNode>>,
    /// Where each indexed source string is held, for writing references.
    strings: HashMap<Str, SourceString>,
}

#[derive(Default)]
struct Layer {
    versions: HashMap<String, Version>,
    /// The version each known value is.
    version_of: HashMap<Id, String>,
    /// The newest version each known value is part of.
    owners: HashMap<Id, String>,
    /// Registration order, to prefer the newest when choosing a base.
    order: HashMap<String, u64>,
    /// The newest version registered for each log.
    latest_of_log: HashMap<String, String>,
    /// Known versions read most recently as step inputs, newest first.
    recent_inputs: Vec<String>,
    writes_source_refs: bool,
    writes_records: bool,
}

#[derive(Clone, Debug)]
struct Version {
    log_id: String,
    value: Id,
    bytes_since_full: u64,
    records_since_full: u64,
    measured: Option<Measured>,
}

/// A value's measured size, and its version's `bytes_since_full` then.
#[derive(Clone, Copy, Debug)]
struct Measured {
    bytes: u64,
    at: u64,
}

/// A source's long strings, in a tree keyed by the payload's own keys and
/// indexes.
enum SourceNode {
    String(Str),
    Map(HashMap<SourceKey, Arc<SourceNode>>),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum SourceKey {
    Index(u32),
    Name(Str),
}

#[derive(Clone)]
struct SourceString {
    id: String,
    path: Vec<SourceKey>,
}

impl Default for StateContext {
    fn default() -> Self {
        StateContext::new()
    }
}

impl StateContext {
    /// A context that knows nothing yet.
    pub fn new() -> Self {
        StateContext {
            arena: Arena::default(),
            serial: CONTEXTS.fetch_add(1, Ordering::Relaxed),
            marks_identity: false,
            layers: vec![Layer {
                writes_source_refs: true,
                writes_records: true,
                ..Layer::default()
            }],
            registrations: 0,
            sources: HashMap::new(),
            strings: HashMap::new(),
        }
    }

    /// Reads a step's input: [`StateContext::read`] as a step input, and
    /// what the step's output is written with. The step sees every version
    /// this context knows when its output is written, but the versions it
    /// writes are its own: they join the context only when replay reads the
    /// step's committed output, so steps never build on each other's
    /// uncommitted output. A step whose input lacks [`STATE_REFS_FIELD`]
    /// writes no records.
    pub fn read_step_input(
        &mut self,
        text: &[u8],
    ) -> Result<(Option<String>, StepState), StateError> {
        let plain = self.read(text, true)?;
        let top = self.top();
        let step = StepState {
            recent_inputs: top.recent_inputs.clone(),
            writes_records: top.writes_records && (is_marked(text) || is_argument_list(text)),
            writes_source_refs: top.writes_source_refs,
        };
        Ok((plain, step))
    }

    /// Writes a step's output, as [`StateContext::write`] does, in the step's
    /// own layer, which is dropped after.
    pub fn write_step_output(
        &mut self,
        step: &StepState,
        text: &[u8],
        allocate: &mut dyn FnMut() -> String,
    ) -> Result<Option<String>, StateError> {
        self.in_step_layer(step, |context| {
            context.write(text, Write::StepOutput, allocate)
        })
    }

    /// Runs `f` in a layer of the step's own, which is dropped after.
    fn in_step_layer<T>(&mut self, step: &StepState, f: impl FnOnce(&mut Self) -> T) -> T {
        self.layers.push(Layer {
            recent_inputs: step.recent_inputs.clone(),
            writes_source_refs: step.writes_source_refs,
            writes_records: step.writes_records,
            ..Layer::default()
        });
        let written = f(self);
        self.layers.pop();
        written
    }

    /// Sets whether the values read are handed to the host with the
    /// identity of their objects: each object of a value rebuilt from a
    /// record is wrapped as `["Frozen", index, token]`, except the parts of
    /// typed values other than a `Map`'s or `Set`'s contents. A host that
    /// marks the object with the same token when it writes it again has it
    /// written as the object the context rebuilt.
    pub fn set_marks_identity(&mut self, marks: bool) {
        self.marks_identity = marks;
    }

    /// Sets whether changes refer to source strings. A context rebuilt from
    /// the whole log registers every hook payload, but replay registers only
    /// those it delivers, so only replay's context may refer to them.
    pub fn set_writes_source_refs(&mut self, writes: bool) {
        self.top_mut().writes_source_refs = writes;
    }

    /// Registers the long strings of a payload later state may refer to:
    /// a hook payload or the run's input, as read, under its
    /// [`state_source_id`]. A source already registered is kept as it was.
    pub fn add_source(&mut self, id: &str, text: &[u8]) -> Result<(), StateError> {
        checked_id(id, "Invalid state source id")?;
        if self.sources.contains_key(id) {
            return Ok(());
        }
        let items = parse_items(text)?;
        self.add_source_items(id, &items, items.root);
        Ok(())
    }

    /// Reads a payload: the values its records stand for, rebuilt and
    /// registered. Returns the payload with its records replaced by their
    /// values, and a step input's [`STATE_REFS_FIELD`] removed, or `None`
    /// when it holds neither. A step input's versions are not registered,
    /// but the versions it refers to become the context's most recent
    /// inputs.
    pub fn read(&mut self, text: &[u8], input: bool) -> Result<Option<String>, StateError> {
        let has_records = contains(text, STATE_REF_REDUCER.as_bytes());
        if !has_records && !(input && contains(text, STATE_REFS_FIELD.as_bytes())) {
            return Ok(None);
        }
        // A marked input without records only loses its marker.
        if !has_records && let Some(outline) = Outline::of(text) {
            return Ok(outline.unmarked());
        }
        let items = parse_items(text)?;
        let mut reader = Reader {
            items: &items,
            visited: HashSet::new(),
            values: HashMap::new(),
            hydrating: HashSet::new(),
            register: !input,
            aliases: PayloadAliases::new(&items),
        };
        if has_records {
            reader.visit(self, items.root, 0)?;
        }
        let records = std::mem::take(&mut reader.values);
        let strip = input && marked(&items);
        if records.is_empty() && !strip {
            return Ok(None);
        }
        let mut emit = Emit::new(&items);
        emit.records = records;
        emit.strip_mark = strip;
        emit.marks_identity = self.marks_identity;
        Ok(Some(emit.finish(self)))
    }

    /// Reads a payload of the run's log into the context without keeping
    /// the values: a step output's versions, and, under `source`, the
    /// payload's strings, as rebuilding the context from the log does.
    pub fn ingest(&mut self, text: &[u8], source: Option<&str>) -> Result<(), StateError> {
        let plain = self.read(text, false)?;
        if let Some(source) = source {
            checked_id(source, "Invalid state source id")?;
            if !self.sources.contains_key(source) {
                let items = parse_items(plain.as_ref().map_or(text, |plain| plain.as_bytes()))?;
                self.add_source_items(source, &items, items.root);
            }
        }
        Ok(())
    }

    /// Whether reading a payload needs versions or sources this context
    /// lacks, so the step must rebuild its context from the run's log. The
    /// payload is read as [`StateContext::ingest`] reads it, and nothing it
    /// holds is remembered.
    pub fn needs_recovery(&mut self, text: &[u8]) -> bool {
        if !contains(text, STATE_REF_REDUCER.as_bytes()) {
            return false;
        }
        let registrations = self.registrations;
        let sources = self.sources.clone();
        let strings = self.strings.clone();
        self.layers.push(Layer::default());
        let failed = self.read(text, false).is_err();
        self.layers.pop();
        self.registrations = registrations;
        self.sources = sources;
        self.strings = strings;
        failed
    }

    /// Writes a payload: the frozen values it marks ([`FROZEN_TAG`]) as
    /// records, and a step input's [`STATE_REFS_FIELD`]. Returns the payload
    /// rewritten, or `None` when nothing changes. `allocate` names each new
    /// log and version.
    pub fn write(
        &mut self,
        text: &[u8],
        write: Write,
        allocate: &mut dyn FnMut() -> String,
    ) -> Result<Option<String>, StateError> {
        // A payload that marks nothing frozen only gets a step input's
        // marker.
        if !contains(text, FROZEN_TAG_TEXT.as_bytes()) {
            if write == Write::StepOutput {
                return Ok(None);
            }
            if let Some(outline) = Outline::of(text) {
                return Ok(outline.marked());
            }
        }
        let mut items = parse_items(text)?;
        let marks = unwrap_frozen(&mut items);
        self.write_items(&items, write, marks, allocate)
    }

    /// Writes parsed payload items, with the values they mark frozen.
    fn write_items(
        &mut self,
        items: &Items,
        write: Write,
        marks: Option<Marks>,
        allocate: &mut dyn FnMut() -> String,
    ) -> Result<Option<String>, StateError> {
        let mark = write == Write::StepInput && envelope(items);
        let mut emit = Emit::new(items);
        if self.top().writes_records
            && let Some(marks) = &marks
        {
            emit.zone = zone(items, mark, &marks.targets);
            if emit.zone.iter().any(|&z| z) {
                emit.take_identity(self, marks);
            } else {
                emit.zone.clear();
            }
        }
        if emit.zone.is_empty() && !mark && marks.is_none() {
            return Ok(None);
        }
        emit.mark = mark;
        emit.register = write == Write::StepOutput;
        emit.allocate = Some(allocate);
        Ok(Some(emit.finish(self)))
    }

    fn top(&self) -> &Layer {
        self.layers.last().expect("a context has a layer")
    }

    fn top_mut(&mut self) -> &mut Layer {
        self.layers.last_mut().expect("a context has a layer")
    }

    fn version(&self, id: &str) -> Option<&Version> {
        self.layers
            .iter()
            .rev()
            .find_map(|layer| layer.versions.get(id))
    }

    fn version_of_value(&self, value: Id) -> Option<&String> {
        self.layers
            .iter()
            .rev()
            .find_map(|layer| layer.version_of.get(&value))
    }

    fn owner_of(&self, value: Id) -> Option<&String> {
        self.layers
            .iter()
            .rev()
            .find_map(|layer| layer.owners.get(&value))
    }

    /// The newest version of a log this context registered.
    fn latest_version_of(&self, log_id: &str) -> Option<&Version> {
        self.layers.iter().rev().find_map(|layer| {
            layer
                .latest_of_log
                .get(log_id)
                .and_then(|version| layer.versions.get(version))
        })
    }

    /// The token the host is handed an object with.
    fn token(&self, node: Id) -> String {
        format!("{}.{node}", self.serial)
    }

    /// The object a host's token stands for, when this context handed it
    /// out.
    fn token_node(&self, token: &[u16]) -> Option<Id> {
        let token = String::from_utf16(token).ok()?;
        let (serial, node) = token.split_once('.')?;
        if serial.parse::<u64>().ok()? != self.serial {
            return None;
        }
        let node: Id = node.parse().ok()?;
        ((node as usize) < self.arena.len() && self.arena.is_object(node)).then_some(node)
    }

    fn rank(&self, version: &str) -> u64 {
        self.layers
            .iter()
            .rev()
            .find_map(|layer| layer.order.get(version))
            .copied()
            .unwrap_or(0)
    }

    /// A version this context can write a reference to.
    fn is_known(&self, value: Id) -> bool {
        self.version_of_value(value)
            .is_some_and(|version| self.version(version).is_some())
    }

    /// Remembers a version, its value, and which values it holds.
    fn register(&mut self, version: String, entry: Version) {
        self.registrations += 1;
        let rank = self.registrations;
        let value = entry.value;
        let layer = self.layers.last_mut().expect("a context has a layer");
        layer.order.insert(version.clone(), rank);
        layer
            .latest_of_log
            .insert(entry.log_id.clone(), version.clone());
        layer.versions.insert(version.clone(), entry);
        if !self.arena.is_object(value) {
            return;
        }
        self.top_mut().version_of.insert(value, version.clone());
        // Values already known belong to this newer version too; their
        // insides were indexed when first seen.
        let mut stack = vec![value];
        while let Some(node) = stack.pop() {
            if !self.arena.is_object(node) {
                continue;
            }
            let known = self.owner_of(node).is_some();
            self.top_mut().owners.insert(node, version.clone());
            if known || self.arena.is_trusted_leaf(node) {
                continue;
            }
            stack.extend(self.arena.children(node, false));
        }
    }

    /// The known version a new value was most likely made from: the one
    /// most of its unchanged parts belong to, newest first on a tie. A known
    /// version held whole is contained, not built on.
    fn find_base(&mut self, value: Id) -> Option<String> {
        let mut counts: Vec<(String, u64)> = Vec::new();
        let mut stack = vec![value];
        while let Some(node) = stack.pop() {
            if !self.arena.is_object(node) {
                continue;
            }
            if node != value && self.version_of_value(node).is_some() {
                continue;
            }
            let owner = if node == value {
                None
            } else {
                self.owner_of(node).cloned()
            };
            if let Some(owner) = owner {
                match counts.iter_mut().find(|(version, _)| *version == owner) {
                    Some(entry) => entry.1 += 1,
                    None => counts.push((owner, 1)),
                }
                continue;
            }
            if self.arena.is_trusted_leaf(node) {
                continue;
            }
            stack.extend(self.arena.children(node, false));
        }
        if counts.is_empty() {
            return self.closest_input(value);
        }
        let mut best: Option<(String, u64)> = None;
        for (version, count) in counts {
            if self.version(&version).is_none() {
                continue;
            }
            let better = match &best {
                None => true,
                Some((best_version, best_count)) => {
                    count > *best_count
                        || (count == *best_count && self.rank(&version) > self.rank(best_version))
                }
            };
            if better {
                best = Some((version, count));
            }
        }
        best.map(|(version, _)| version)
    }

    /// Of the versions recently read as step inputs, the one a new value
    /// differs least from, unless every one would be replaced whole.
    fn closest_input(&mut self, value: Id) -> Option<String> {
        let mut best: Option<String> = None;
        let mut best_bytes = u64::MAX;
        for version in self.top().recent_inputs.clone() {
            let Some(entry) = self.version(&version) else {
                continue;
            };
            let ops = diff(&self.arena, entry.value, value);
            if ops.iter().any(StateOp::replaces_whole) {
                continue;
            }
            let bytes = ops_bytes(&mut self.arena, &ops);
            if best.is_none() || bytes < best_bytes {
                best = Some(version);
                best_bytes = bytes;
            }
        }
        best
    }

    /// Whether to write a value whole: its changes since the last whole
    /// copy pass [`SNAPSHOT_MIN_BYTES`] and half its size. A measurement is
    /// reused while the changes since it can't have grown enough for the
    /// rule to fire.
    fn snapshot_rule(
        &mut self,
        value: Id,
        bytes_since_full: u64,
        measured: Option<Measured>,
    ) -> (bool, Option<Measured>) {
        if bytes_since_full <= SNAPSHOT_MIN_BYTES {
            return (false, measured);
        }
        if let Some(measured) = measured
            && bytes_since_full >= measured.at
        {
            let at_least = measured.bytes as i128 - (bytes_since_full - measured.at) as i128;
            if 2 * bytes_since_full as i128 <= at_least {
                return (false, Some(measured));
            }
        }
        let bytes = match self.arena.json(value) {
            Json::Len(n) => n,
            Json::Undefined | Json::Throws => 0,
        };
        (
            2 * bytes_since_full > bytes,
            Some(Measured {
                bytes,
                at: bytes_since_full,
            }),
        )
    }

    fn add_source_items(&mut self, id: &str, items: &Items, root: i64) {
        let id_bytes = text::json_string_len(&utf16(id));
        let mut walk = SourceWalk {
            items,
            id,
            id_bytes,
            path: Vec::new(),
            read: HashMap::new(),
            strings: &mut self.strings,
        };
        let node = walk
            .walk(root, 2)
            .unwrap_or_else(|| Arc::new(SourceNode::Map(HashMap::new())));
        self.sources.insert(id.to_owned(), node);
    }

    /// The string a source holds at a path, as it was registered.
    fn source_string(&self, id: &str, path: &[Key]) -> Result<Str, StateError> {
        let Some(mut node) = self.sources.get(id) else {
            return Err(StateError::Missing(format!(
                "Missing workflow state source {id}"
            )));
        };
        for key in path {
            let key = match key {
                Key::Index(n) if *n >= 0.0 && n.fract() == 0.0 => SourceKey::Index(*n as u32),
                Key::Index(_) => {
                    return Err(StateError::Missing(
                        "Missing workflow state source field".into(),
                    ));
                }
                Key::Name(name) => SourceKey::Name(name.clone()),
            };
            node = match node.as_ref() {
                SourceNode::Map(children) => children.get(&key).ok_or_else(|| {
                    StateError::Missing("Missing workflow state source field".into())
                })?,
                SourceNode::String(_) => {
                    return Err(StateError::Missing(
                        "Missing workflow state source field".into(),
                    ));
                }
            };
        }
        match node.as_ref() {
            SourceNode::String(s) => Ok(s.clone()),
            SourceNode::Map(_) => Err(StateError::Missing(
                "Missing workflow state source field".into(),
            )),
        }
    }

    /// Revives a record: the value it stands for.
    fn revive(
        &mut self,
        record: Id,
        items: &Items,
        record_item: i64,
        register: bool,
        aliases: &mut PayloadAliases,
    ) -> Result<Id, StateError> {
        let field = |arena: &Arena, name: &str| -> Option<Id> {
            match arena.get(record) {
                Value::Object { entries, .. } => entries
                    .iter()
                    .find(|(key, _)| utf16_eq(key, name))
                    .map(|(_, id)| *id),
                _ => None,
            }
        };
        let kind = field(&self.arena, "kind").and_then(|id| string_of(&self.arena, id));
        let kind = kind
            .map(|kind| String::from_utf16_lossy(&kind))
            .unwrap_or_default();
        match kind.as_str() {
            "source" => {
                let id = field(&self.arena, "id").and_then(|id| string_of(&self.arena, id));
                let id = id
                    .map(|id| String::from_utf16_lossy(&id))
                    .unwrap_or_default();
                checked_id(&id, "Invalid state source id")?;
                let value = field(&self.arena, "value").unwrap_or_else(|| self.arena.undefined());
                if !self.sources.contains_key(&id)
                    && let Some(Item::Object { entries, .. }) = usize::try_from(record_item)
                        .ok()
                        .and_then(|index| items.items.get(index))
                    && let Some((_, at)) = entries.iter().find(|(key, _)| utf16_eq(key, "value"))
                {
                    self.add_source_items(&id, items, *at);
                }
                Ok(value)
            }
            "ref" | "patch" | "full" => {
                let log_id = field(&self.arena, "logId").and_then(|id| string_of(&self.arena, id));
                let log_id = checked_id_utf16(log_id, "Invalid workflow state log")?;
                let version =
                    field(&self.arena, "version").and_then(|id| string_of(&self.arena, id));
                let version = checked_id_utf16(version, "Invalid workflow state version")?;
                let known = self.version(&version).cloned();
                if kind == "ref" {
                    let Some(known) = known.filter(|known| known.log_id == log_id) else {
                        return Err(StateError::Missing(format!(
                            "Missing workflow state version {log_id}:{version}"
                        )));
                    };
                    if !register {
                        let recent = &mut self.top_mut().recent_inputs;
                        recent.retain(|v| *v != version);
                        recent.insert(0, version);
                        recent.truncate(MAX_RECENT_INPUTS);
                    }
                    return Ok(known.value);
                }
                if let Some(known) = known {
                    return Ok(known.value);
                }
                let (value, bytes_since_full, records_since_full) = if kind == "full" {
                    let fresh =
                        field(&self.arena, "value").unwrap_or_else(|| self.arena.undefined());
                    let value = self.share_with_previous(&log_id, &version, fresh, aliases);
                    (value, 0, 0)
                } else {
                    let base_id = field(&self.arena, "base");
                    let base = base_id
                        .and_then(|id| string_of(&self.arena, id))
                        .map(|s| String::from_utf16_lossy(&s))
                        .and_then(|name| self.version(&name).cloned())
                        .filter(|base| base.log_id == log_id);
                    let Some(base) = base else {
                        let shown =
                            base_id.map_or("undefined".to_owned(), |id| display(&self.arena, id));
                        return Err(StateError::Missing(format!(
                            "Missing workflow state base {log_id}:{shown}"
                        )));
                    };
                    let ops = field(&self.arena, "ops");
                    let ops = match ops {
                        Some(ops) if matches!(self.arena.get(ops), Value::Array(_)) => ops,
                        _ => return Err(StateError::invalid("Invalid workflow state change")),
                    };
                    let ops = self.resolve_source_refs(ops)?;
                    let ops = self.parse_ops(ops)?;
                    let value = apply(&mut self.arena, base.value, &ops)?;
                    let bytes = base.bytes_since_full + ops_bytes(&mut self.arena, &ops);
                    (value, bytes, base.records_since_full + 1)
                };
                self.arena.deep_freeze(value);
                if register {
                    self.register(
                        version,
                        Version {
                            log_id,
                            value,
                            bytes_since_full,
                            records_since_full,
                            measured: None,
                        },
                    );
                }
                Ok(value)
            }
            _ => Err(StateError::invalid("Unknown workflow state record")),
        }
    }

    /// A whole copy read from the log, rebuilt on the newest version of its
    /// log this context knows, so the objects it shares with that version
    /// are the same objects, as the Workflow SDK's `shareWithPrevious`.
    /// Objects the payload also holds outside the record stay as read.
    fn share_with_previous(
        &mut self,
        log_id: &str,
        version: &str,
        fresh: Id,
        aliases: &mut PayloadAliases,
    ) -> Id {
        let Some(previous) = self.latest_version_of(log_id).map(|entry| entry.value) else {
            return fresh;
        };
        if !self.arena.is_object(previous) || !self.arena.is_object(fresh) {
            return fresh;
        }
        let Some(pinned) = aliases.pinned(&self.arena, log_id, version, fresh) else {
            return fresh;
        };
        share_state(
            &mut self.arena,
            previous,
            fresh,
            &mut HashMap::new(),
            &pinned,
        )
    }

    /// Replaces the source references in a change with the strings they
    /// stand for.
    fn resolve_source_refs(&mut self, id: Id) -> Result<Id, StateError> {
        match self.arena.get(id).clone() {
            Value::Typed { tag, parts } if utf16_eq(&tag, STATE_SOURCE_REDUCER) => {
                let Some(Leaf::Value(pair)) = parts.first() else {
                    return Err(StateError::invalid("Invalid state source id"));
                };
                let Value::Array(pair) = self.arena.get(*pair).clone() else {
                    return Err(StateError::invalid("Invalid state source id"));
                };
                let source = pair
                    .first()
                    .copied()
                    .flatten()
                    .and_then(|id| string_of(&self.arena, id));
                let source = checked_id_utf16(source, "Invalid state source id")?;
                let path = match pair
                    .get(1)
                    .copied()
                    .flatten()
                    .map(|p| self.arena.get(p).clone())
                {
                    Some(Value::Array(path)) => path
                        .iter()
                        .map(|key| match key {
                            Some(key) => key_of(&self.arena, *key),
                            None => Err(StateError::Missing(
                                "Missing workflow state source field".into(),
                            )),
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                    _ => {
                        return Err(StateError::Missing(
                            "Missing workflow state source field".into(),
                        ));
                    }
                };
                let s = self.source_string(&source, &path)?;
                Ok(self.arena.string(s))
            }
            Value::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items.iter() {
                    out.push(match item {
                        Some(item) => Some(self.resolve_source_refs(*item)?),
                        None => None,
                    });
                }
                Ok(self.arena.add(Value::Array(out.into())))
            }
            Value::Object {
                null_proto,
                entries,
            } => {
                let mut out = Vec::with_capacity(entries.len());
                for (key, value) in entries.iter() {
                    out.push((key.clone(), self.resolve_source_refs(*value)?));
                }
                Ok(self.arena.add(Value::Object {
                    null_proto,
                    entries: out.into(),
                }))
            }
            _ => Ok(id),
        }
    }

    /// Reads a record's changes.
    fn parse_ops(&mut self, ops: Id) -> Result<Vec<StateOp>, StateError> {
        let invalid = || StateError::invalid("Invalid workflow state change");
        let Value::Array(items) = self.arena.get(ops).clone() else {
            return Err(invalid());
        };
        let mut out = Vec::with_capacity(items.len());
        for item in items.iter() {
            let undefined = self.arena.undefined();
            let item = item.unwrap_or(undefined);
            let Value::Object { entries, .. } = self.arena.get(item).clone() else {
                return Err(invalid());
            };
            let field = |name: &str| {
                entries
                    .iter()
                    .find(|(key, _)| utf16_eq(key, name))
                    .map(|(_, id)| *id)
            };
            let path = match field("path").map(|p| self.arena.get(p).clone()) {
                Some(Value::Array(path)) => path
                    .iter()
                    .map(|key| {
                        key.ok_or_else(invalid)
                            .and_then(|key| key_of(&self.arena, key))
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                _ => return Err(invalid()),
            };
            let op = field("op")
                .and_then(|op| string_of(&self.arena, op))
                .map(|op| String::from_utf16_lossy(&op))
                .unwrap_or_default();
            out.push(match op.as_str() {
                "set" => StateOp::Set {
                    path,
                    value: field("value").unwrap_or(undefined),
                },
                "append" => match field("items").map(|items| self.arena.get(items).clone()) {
                    Some(Value::Array(items)) => StateOp::Append {
                        path,
                        items: items.iter().map(|item| item.unwrap_or(undefined)).collect(),
                    },
                    _ => return Err(invalid()),
                },
                "order" => match field("keys").map(|keys| self.arena.get(keys).clone()) {
                    Some(Value::Array(keys)) => StateOp::Order {
                        path,
                        keys: keys
                            .iter()
                            .map(|key| match key.map(|key| key_of(&self.arena, key)) {
                                Some(Ok(Key::Name(name))) => Ok(name),
                                Some(Ok(Key::Index(n))) => Ok(utf16(&text::js_number(n))),
                                _ => Err(invalid()),
                            })
                            .collect::<Result<Vec<_>, _>>()?,
                    },
                    _ => return Err(invalid()),
                },
                // The Workflow SDK applies any other change as a delete.
                _ => StateOp::Del { path },
            });
        }
        Ok(out)
    }
}

/// Reads a payload's records in the order devalue revives them.
struct Reader<'a> {
    items: &'a Items,
    visited: HashSet<i64>,
    /// The values of the `StateRefV1` items read, by index.
    values: HashMap<i64, Id>,
    /// The record items being read, to refuse a record that holds itself.
    hydrating: HashSet<i64>,
    register: bool,
    aliases: PayloadAliases<'a>,
}

impl Reader<'_> {
    /// Walks a part of the payload outside any record, reading the records
    /// it holds.
    fn visit(
        &mut self,
        context: &mut StateContext,
        at: i64,
        depth: usize,
    ) -> Result<(), StateError> {
        if at < 0 || !self.visited.insert(at) {
            return Ok(());
        }
        if depth > MAX_GRAPH_DEPTH {
            return Err(StateError::invalid("payload nested too deeply"));
        }
        match item(self.items, at)? {
            Item::Primitive(_) => {}
            Item::Array { slots, .. } => {
                for (_, value) in slots {
                    self.visit(context, *value, depth + 1)?;
                }
            }
            Item::Object { entries, .. } => {
                for (_, value) in entries {
                    self.visit(context, *value, depth + 1)?;
                }
            }
            Item::Tagged { tag, .. } if utf16_eq(tag, STATE_REF_REDUCER) => {
                self.record(context, at, depth)?;
            }
            Item::Tagged { parts, .. } => {
                for part in parts {
                    if let Part::Ref(value) = part {
                        self.visit(context, *value, depth + 1)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Reads a `StateRefV1` item: its record, then the value it stands for.
    fn record(
        &mut self,
        context: &mut StateContext,
        at: i64,
        depth: usize,
    ) -> Result<Id, StateError> {
        if let Some(&value) = self.values.get(&at) {
            return Ok(value);
        }
        let Item::Tagged { parts, .. } = item(self.items, at)? else {
            return Err(StateError::invalid("Invalid workflow state record"));
        };
        let Some(Part::Ref(record)) = parts.first().cloned() else {
            return Err(StateError::invalid("Invalid workflow state record"));
        };
        let fields = self.hydrate(context, record, depth + 1)?;
        let value = context.revive(fields, self.items, record, self.register, &mut self.aliases)?;
        self.values.insert(at, value);
        Ok(value)
    }

    /// The value of a part of a record, with the records it holds read.
    fn hydrate(
        &mut self,
        context: &mut StateContext,
        at: i64,
        depth: usize,
    ) -> Result<Id, StateError> {
        if depth > MAX_GRAPH_DEPTH {
            return Err(StateError::invalid("payload nested too deeply"));
        }
        if at < 0 {
            return constant(&mut context.arena, at);
        }
        if let Some(&value) = self.values.get(&at) {
            return Ok(value);
        }
        if !self.hydrating.insert(at) {
            return Err(StateError::invalid("Invalid circular reference"));
        }
        let value = match item(self.items, at)? {
            Item::Primitive(primitive) => context.arena.add(Value::Primitive(primitive.clone())),
            Item::Array { len, slots } => {
                let mut values = vec![None; *len as usize];
                for (index, slot) in slots {
                    values[*index as usize] = Some(self.hydrate(context, *slot, depth + 1)?);
                }
                context.arena.add(Value::Array(values.into()))
            }
            Item::Object {
                null_proto,
                entries,
            } => {
                let mut values = Vec::with_capacity(entries.len());
                for (key, value) in entries {
                    values.push((key.clone(), self.hydrate(context, *value, depth + 1)?));
                }
                context.arena.add(Value::Object {
                    null_proto: *null_proto,
                    entries: values.into(),
                })
            }
            Item::Tagged { tag, .. } if utf16_eq(tag, STATE_REF_REDUCER) => {
                self.hydrating.remove(&at);
                return self.record(context, at, depth);
            }
            Item::Tagged { tag, parts } => {
                let mut leaves = Vec::with_capacity(parts.len());
                for part in parts {
                    leaves.push(match part {
                        Part::Ref(value) => {
                            Leaf::Value(self.hydrate(context, *value, depth + 1)?)
                        }
                        Part::String(s) => Leaf::String(s.clone()),
                        Part::Number(n) => Leaf::Number(*n),
                    });
                }
                context.arena.add(Value::Typed {
                    tag: tag.clone(),
                    parts: leaves.into(),
                })
            }
        };
        self.hydrating.remove(&at);
        self.values.insert(at, value);
        Ok(value)
    }
}

/// Walks a source payload for its long strings.
struct SourceWalk<'a> {
    items: &'a Items,
    id: &'a str,
    id_bytes: u64,
    path: Vec<SourceKey>,
    /// The subtree each object read had at each depth.
    read: HashMap<(i64, usize), Option<Arc<SourceNode>>>,
    strings: &'a mut HashMap<Str, SourceString>,
}

impl SourceWalk<'_> {
    fn walk(&mut self, at: i64, path_bytes: u64) -> Option<Arc<SourceNode>> {
        if self.path.len() > MAX_PATH || at < 0 {
            return None;
        }
        let item = self.items.items.get(at as usize)?;
        if let Item::Primitive(Primitive::String(s)) = item {
            if s.len() < SOURCE_STRING_MIN {
                return None;
            }
            if self.id_bytes + path_bytes < s.len() as u64
                && self.strings.len() < MAX_SOURCE_STRINGS
                && !self.strings.contains_key(s)
            {
                self.strings.insert(
                    s.clone(),
                    SourceString {
                        id: self.id.to_owned(),
                        path: self.path.clone(),
                    },
                );
            }
            return Some(Arc::new(SourceNode::String(s.clone())));
        }
        let depth = self.path.len();
        if let Some(node) = self.read.get(&(at, depth)) {
            return node.clone();
        }
        // Reached again at this depth while being read: a cycle, whose
        // subtree is the one being built.
        self.read.insert((at, depth), None);
        let children: Vec<(SourceKey, i64, u64)> = match item {
            Item::Array { slots, .. } => slots
                .iter()
                .map(|(index, value)| {
                    (
                        SourceKey::Index(*index),
                        *value,
                        index.to_string().len() as u64,
                    )
                })
                .collect(),
            Item::Object { entries, .. } => entries
                .iter()
                .map(|(key, value)| {
                    (
                        SourceKey::Name(key.clone()),
                        *value,
                        text::json_string_len(key),
                    )
                })
                .collect(),
            _ => Vec::new(),
        };
        let mut node: Option<HashMap<SourceKey, Arc<SourceNode>>> = None;
        for (key, value, key_bytes) in children {
            self.path.push(key.clone());
            let found = self.walk(value, path_bytes + 1 + key_bytes);
            self.path.pop();
            if let Some(found) = found {
                node.get_or_insert_with(HashMap::new).insert(key, found);
            }
        }
        let node = node.map(|node| Arc::new(SourceNode::Map(node)));
        self.read.insert((at, depth), node.clone());
        node
    }
}

/// A thing devalue writes: an item of the payload, a value of the context,
/// or one the writer makes.
#[derive(Clone, Debug)]
enum Thing {
    /// An item of the payload, or a devalue constant.
    Item(i64),
    Primitive(Primitive),
    /// A value of the context, each of its objects written once.
    Value(Id),
    /// A value of the context written as part of a typed value, never
    /// wrapped with its token: its objects to this many levels down are
    /// written so too.
    Bare(Id, u32),
    Made(usize),
}

/// A value the writer makes: a record, its changes and their parts.
#[derive(Clone, Debug)]
enum Made {
    Object(Vec<(Str, Thing)>),
    Array(Vec<Option<Thing>>),
    /// A shallow copy of a payload item, as a record's whole value.
    Copy(i64),
    /// A reference to a source string: devalue writes `[id, path]`.
    SourceRef {
        id: Str,
        path: usize,
    },
}

/// Identity in devalue's index: payload items, the context's objects and
/// made values by who they are, primitives by value.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Identity {
    Item(i64),
    /// An object of the context, wrapped with its token when the host is
    /// handed tokens.
    Node(Id),
    /// An object of the context, without the wrapper.
    Inner(Id),
    Made(usize),
    Primitive(Primitive),
}

/// The values a payload marks frozen.
struct Marks {
    /// The items marked.
    targets: Vec<i64>,
    /// The items marked with a token, and the token.
    tokens: Vec<(i64, Str)>,
    /// The items marked without a token: values the host froze.
    frozen: HashSet<i64>,
}

/// Items matched with the context's objects while checking a token.
#[derive(Default)]
struct Tentative {
    items: HashMap<i64, Id>,
    nodes: HashSet<Id>,
}

/// devalue's `stringify`, over a payload as JavaScript would hold it, with
/// the Workflow SDK's state reducer.
struct Emit<'a, 'b> {
    items: &'a Items,
    out: Vec<String>,
    index: HashMap<Identity, i64>,
    made: Vec<Made>,
    /// Payload items inside a record being written, which are not records.
    inside: HashSet<i64>,
    /// Payload items tracked state may be found in.
    zone: Vec<bool>,
    /// Each payload item's value, when it has one.
    values: HashMap<i64, Option<Id>>,
    /// The values of the items a reader read: those of `StateRefV1` items,
    /// which it writes instead, and the objects inside them.
    records: HashMap<i64, Id>,
    /// Hand the host the context's objects with their tokens.
    marks_identity: bool,
    /// The context's objects payload items are, by the host's tokens.
    aliases: HashMap<i64, Id>,
    aliased_nodes: HashSet<Id>,
    /// The payload item each object of the payload's values was made from.
    node_items: HashMap<Id, i64>,
    /// Set the step input's [`STATE_REFS_FIELD`].
    mark: bool,
    /// Leave out the step input's [`STATE_REFS_FIELD`].
    strip_mark: bool,
    register: bool,
    allocate: Option<&'b mut dyn FnMut() -> String>,
    /// The path each source string's references share in this write.
    source_paths: HashMap<Str, usize>,
    /// Made objects with a null prototype.
    null_made: HashSet<usize>,
    depth: usize,
}

impl<'a, 'b> Emit<'a, 'b> {
    fn new(items: &'a Items) -> Self {
        Emit {
            items,
            out: Vec::new(),
            index: HashMap::new(),
            made: Vec::new(),
            inside: HashSet::new(),
            zone: Vec::new(),
            values: HashMap::new(),
            records: HashMap::new(),
            marks_identity: false,
            aliases: HashMap::new(),
            aliased_nodes: HashSet::new(),
            node_items: HashMap::new(),
            mark: false,
            strip_mark: false,
            register: false,
            allocate: None,
            source_paths: HashMap::new(),
            null_made: HashSet::new(),
            depth: 0,
        }
    }

    fn finish(mut self, context: &mut StateContext) -> String {
        let root = self.flatten(context, Thing::Item(self.items.root));
        if root < 0 {
            return root.to_string();
        }
        let mut text =
            String::with_capacity(self.out.iter().map(|s| s.len() + 1).sum::<usize>() + 1);
        text.push('[');
        for (index, item) in self.out.iter().enumerate() {
            if index > 0 {
                text.push(',');
            }
            text.push_str(item);
        }
        text.push(']');
        text
    }

    fn allocate(&mut self) -> String {
        (self.allocate.as_mut().expect("a writer allocates ids"))()
    }

    /// devalue's `flatten`: the index a thing is written at.
    fn flatten(&mut self, context: &mut StateContext, thing: Thing) -> i64 {
        let identity = match &thing {
            Thing::Item(at) if *at < 0 => return *at,
            Thing::Item(at) => {
                if let Some(&value) = self.records.get(at) {
                    return self.flatten(context, Thing::Value(value));
                }
                match &self.items.items[*at as usize] {
                    Item::Primitive(primitive) => return self.primitive(primitive.clone()),
                    _ => Identity::Item(*at),
                }
            }
            Thing::Primitive(primitive) => return self.primitive(primitive.clone()),
            Thing::Value(id) | Thing::Bare(id, _) => match context.arena.get(*id) {
                Value::Undefined => return text::UNDEFINED,
                Value::Primitive(primitive) => return self.primitive(primitive.clone()),
                _ => {
                    if let Some(&at) = self.node_items.get(id) {
                        return self.flatten(context, Thing::Item(at));
                    }
                    match thing {
                        Thing::Value(id) if self.marks_identity => Identity::Node(id),
                        _ => Identity::Inner(*id),
                    }
                }
            },
            Thing::Made(n) => Identity::Made(*n),
        };
        if let Some(&index) = self.index.get(&identity) {
            return index;
        }
        let index = self.out.len() as i64;
        self.out.push(String::new());
        self.index.insert(identity, index);
        self.depth += 1;
        let text = match thing {
            Thing::Item(at) => match self.reduce(context, at) {
                Some(record) => {
                    let record = self.flatten(context, Thing::Made(record));
                    format!("[\"{STATE_REF_REDUCER}\",{record}]")
                }
                None => self.write_item(context, at),
            },
            Thing::Made(n) => self.write_made(context, n),
            Thing::Value(id) if self.marks_identity => {
                // The object wrapped with its token.
                let inner = self.flatten(context, Thing::Bare(id, 0));
                let mut text = format!("[\"{FROZEN_TAG}\",{inner},");
                write_string(&utf16(&context.token(id)), &mut text);
                text.push(']');
                text
            }
            Thing::Value(id) => self.write_value(context, id, 0),
            Thing::Bare(id, levels) => self.write_value(context, id, levels),
            Thing::Primitive(_) => unreachable!("written above"),
        };
        self.depth -= 1;
        self.out[index as usize] = text;
        index
    }

    fn primitive(&mut self, primitive: Primitive) -> i64 {
        if let Primitive::Number(bits) = primitive {
            let n = f64::from_bits(bits);
            if n.is_nan() {
                return text::NAN;
            }
            if n == f64::INFINITY {
                return text::POSITIVE_INFINITY;
            }
            if n == f64::NEG_INFINITY {
                return text::NEGATIVE_INFINITY;
            }
            if n == 0.0 && n.is_sign_negative() {
                return text::NEGATIVE_ZERO;
            }
        }
        let identity = Identity::Primitive(primitive.clone());
        if let Some(&index) = self.index.get(&identity) {
            return index;
        }
        let index = self.out.len() as i64;
        self.index.insert(identity, index);
        if let Primitive::BigInt(digits) = primitive {
            // The Workflow SDK's reducer: the digits are an item of their own.
            self.out.push(String::new());
            let digits = self.primitive(Primitive::String(digits));
            self.out[index as usize] = format!("[\"BigInt\",{digits}]");
            return index;
        }
        let mut text = String::new();
        match &primitive {
            Primitive::Null => text.push_str("null"),
            Primitive::Bool(b) => text.push_str(if *b { "true" } else { "false" }),
            Primitive::Number(bits) => text.push_str(&text::js_number(f64::from_bits(*bits))),
            Primitive::String(s) => write_string(s, &mut text),
            Primitive::BigInt(_) => unreachable!("written above"),
        }
        self.out.push(text);
        index
    }

    /// The state reducer on a payload item: a record for a tracked value.
    fn reduce(&mut self, context: &mut StateContext, at: i64) -> Option<usize> {
        if self.zone.is_empty() {
            return None;
        }
        if self.inside.contains(&at) {
            self.mark_inside(context, at);
            return None;
        }
        if !self.zone[at as usize] {
            return None;
        }
        let value = self.value(context, at)?;
        if !context.arena.is_state(value) {
            return None;
        }
        Some(self.reduce_tracked(context, at, value))
    }

    /// Marks a value's children as part of the record being written.
    fn mark_inside(&mut self, context: &mut StateContext, at: i64) {
        let children: Vec<i64> = match &self.items.items[at as usize] {
            Item::Array { slots, .. } => slots.iter().map(|(_, v)| *v).collect(),
            Item::Object { entries, .. } => entries.iter().map(|(_, v)| *v).collect(),
            _ => return,
        };
        for child in children {
            if child >= 0 && self.is_object_item(child) && !self.item_known(context, child) {
                self.inside.insert(child);
            }
        }
    }

    fn is_object_item(&self, at: i64) -> bool {
        !matches!(self.items.items[at as usize], Item::Primitive(_))
    }

    fn item_known(&mut self, context: &mut StateContext, at: i64) -> bool {
        self.value(context, at)
            .is_some_and(|value| context.is_known(value))
    }

    /// A payload item's value, unless it is or holds a cycle: the object a
    /// host's token made it, or one of its own.
    fn value(&mut self, context: &mut StateContext, at: i64) -> Option<Id> {
        let mut on_path = HashSet::new();
        self.node(context, at, &mut on_path, 0)
    }

    fn node(
        &mut self,
        context: &mut StateContext,
        at: i64,
        on_path: &mut HashSet<i64>,
        depth: usize,
    ) -> Option<Id> {
        if at < 0 {
            return constant(&mut context.arena, at).ok();
        }
        if let Some(value) = self.values.get(&at) {
            return *value;
        }
        if let Some(&node) = self.aliases.get(&at) {
            self.values.insert(at, Some(node));
            return Some(node);
        }
        if depth > MAX_GRAPH_DEPTH || !on_path.insert(at) {
            return None;
        }
        let value = match &self.items.items[at as usize] {
            Item::Primitive(primitive) => {
                Some(context.arena.add(Value::Primitive(primitive.clone())))
            }
            Item::Array { len, slots } => {
                let mut values = vec![None; *len as usize];
                let mut ok = true;
                for (index, slot) in slots {
                    match self.node(context, *slot, on_path, depth + 1) {
                        Some(value) => values[*index as usize] = Some(value),
                        None => {
                            ok = false;
                            break;
                        }
                    }
                }
                ok.then(|| context.arena.add(Value::Array(values.into())))
            }
            Item::Object {
                null_proto,
                entries,
            } => {
                let mut values = Vec::with_capacity(entries.len());
                let mut ok = true;
                for (key, value) in entries {
                    match self.node(context, *value, on_path, depth + 1) {
                        Some(value) => values.push((key.clone(), value)),
                        None => {
                            ok = false;
                            break;
                        }
                    }
                }
                ok.then(|| {
                    context.arena.add(Value::Object {
                        null_proto: *null_proto,
                        entries: values.into(),
                    })
                })
            }
            Item::Tagged { tag, parts } => {
                let mut leaves = Vec::with_capacity(parts.len());
                let mut ok = true;
                for part in parts {
                    leaves.push(match part {
                        Part::Ref(value) => match self.node(context, *value, on_path, depth + 1) {
                            Some(value) => Leaf::Value(value),
                            None => {
                                ok = false;
                                break;
                            }
                        },
                        Part::String(s) => Leaf::String(s.clone()),
                        Part::Number(n) => Leaf::Number(*n),
                    });
                }
                ok.then(|| {
                    context.arena.add(Value::Typed {
                        tag: tag.clone(),
                        parts: leaves.into(),
                    })
                })
            }
        };
        on_path.remove(&at);
        if let Some(node) = value
            && context.arena.is_object(node)
        {
            self.node_items.insert(node, at);
        }
        self.values.insert(at, value);
        value
    }

    /// Takes the objects the host's tokens name for the payload items they
    /// mark, where the items hold the same data as the objects, then
    /// freezes the values marked frozen without a token taken.
    fn take_identity(&mut self, context: &mut StateContext, marks: &Marks) {
        for (at, token) in &marks.tokens {
            if !self.zone.get(*at as usize).copied().unwrap_or(false) {
                continue;
            }
            let Some(node) = context.token_node(token) else {
                continue;
            };
            let mut tentative = Tentative::default();
            if self.matches(context, *at, node, &mut tentative, 0) {
                for (item, node) in tentative.items {
                    self.aliases.insert(item, node);
                    self.aliased_nodes.insert(node);
                    self.node_items.insert(node, item);
                }
            }
        }
        // A value taken for an object of the context is as frozen as that
        // object, unless the host froze it again.
        for &target in &marks.targets {
            if target < 0
                || !self.zone[target as usize]
                || (self.aliases.contains_key(&target) && !marks.frozen.contains(&target))
            {
                continue;
            }
            if let Some(node) = self.value(context, target) {
                context.arena.freeze(node);
            }
        }
    }

    /// Whether a payload item holds the same data as an object of the
    /// context, each object it holds matched with one of the object's and
    /// no two with the same.
    fn matches(
        &self,
        context: &StateContext,
        at: i64,
        node: Id,
        tentative: &mut Tentative,
        depth: usize,
    ) -> bool {
        let arena = &context.arena;
        if at < 0 {
            return constant_is(arena, at, node);
        }
        let item = &self.items.items[at as usize];
        if let Item::Primitive(primitive) = item {
            return matches!(arena.get(node), Value::Primitive(p) if p == primitive);
        }
        if let Some(&matched) = self.aliases.get(&at).or_else(|| tentative.items.get(&at)) {
            return matched == node;
        }
        if depth > MAX_GRAPH_DEPTH
            || self.aliased_nodes.contains(&node)
            || !tentative.nodes.insert(node)
        {
            return false;
        }
        tentative.items.insert(at, node);
        match (item, arena.get(node)) {
            (Item::Array { len, slots }, Value::Array(values)) => {
                *len as usize == values.len()
                    && slots.len() == values.iter().flatten().count()
                    && slots
                        .iter()
                        .all(|(index, value)| match values[*index as usize] {
                            Some(child) => {
                                self.matches(context, *value, child, tentative, depth + 1)
                            }
                            None => false,
                        })
            }
            (
                Item::Object {
                    null_proto,
                    entries,
                },
                Value::Object {
                    null_proto: node_null_proto,
                    entries: node_entries,
                },
            ) => {
                null_proto == node_null_proto
                    && entries.len() == node_entries.len()
                    && entries.iter().zip(node_entries.iter()).all(
                        |((key, value), (node_key, child))| {
                            key == node_key
                                && self.matches(context, *value, *child, tentative, depth + 1)
                        },
                    )
            }
            (
                Item::Tagged { tag, parts },
                Value::Typed {
                    tag: node_tag,
                    parts: node_parts,
                },
            ) => {
                tag == node_tag
                    && parts.len() == node_parts.len()
                    && parts
                        .iter()
                        .zip(node_parts.iter())
                        .all(|(part, leaf)| match (part, leaf) {
                            (Part::Ref(value), Leaf::Value(child)) => {
                                self.matches(context, *value, *child, tentative, depth + 1)
                            }
                            (Part::String(a), Leaf::String(b)) => a == b,
                            (Part::Number(a), Leaf::Number(b)) => a == b,
                            _ => false,
                        })
            }
            _ => false,
        }
    }

    /// The record a tracked value is written as.
    fn reduce_tracked(&mut self, context: &mut StateContext, at: i64, value: Id) -> usize {
        if let Some(known) = context.version_of_value(value).cloned()
            && let Some(entry) = context.version(&known)
        {
            let log_id = entry.log_id.clone();
            return self.reference(&log_id, &known);
        }
        let base_version = context.find_base(value);
        let base = base_version
            .as_ref()
            .and_then(|v| context.version(v))
            .cloned();
        if let (Some(base_version), Some(base)) = (base_version, base) {
            let ops = diff(&context.arena, base.value, value);
            // The same data as a known version: refer to it.
            if ops.is_empty() {
                if self.register {
                    context
                        .top_mut()
                        .version_of
                        .insert(value, base_version.clone());
                }
                return self.reference(&base.log_id, &base_version);
            }
            let bytes_since_full = base.bytes_since_full + ops_bytes(&mut context.arena, &ops);
            let records_since_full = base.records_since_full + 1;
            let (snapshot, measured) =
                context.snapshot_rule(value, bytes_since_full, base.measured);
            let snapshot = snapshot || records_since_full >= SNAPSHOT_MAX_RECORDS;
            // A change that replaces the whole value is stored as that value.
            let replaces_whole = ops.iter().any(StateOp::replaces_whole);
            if !snapshot && !replaces_whole {
                let version = self.allocate();
                if self.register {
                    context.register(
                        version.clone(),
                        Version {
                            log_id: base.log_id.clone(),
                            value,
                            bytes_since_full,
                            records_since_full,
                            measured,
                        },
                    );
                }
                let carried = self.carried(context, at, &ops);
                for item in carried {
                    if item >= 0 && self.is_object_item(item) && !self.item_known(context, item) {
                        self.inside.insert(item);
                    }
                }
                let ops = self.write_ops(context, at, &ops);
                return self.made(Made::Object(vec![
                    (utf16("kind"), prim_str("patch")),
                    (utf16("logId"), prim_str(&base.log_id)),
                    (utf16("base"), prim_str(&base_version)),
                    (utf16("version"), prim_str(&version)),
                    (utf16("ops"), ops),
                ]));
            }
            return self.write_full(context, at, value, base.log_id, measured);
        }
        let log_id = self.allocate();
        self.write_full(context, at, value, log_id, None)
    }

    fn reference(&mut self, log_id: &str, version: &str) -> usize {
        self.made(Made::Object(vec![
            (utf16("kind"), prim_str("ref")),
            (utf16("logId"), prim_str(log_id)),
            (utf16("version"), prim_str(version)),
        ]))
    }

    fn write_full(
        &mut self,
        context: &mut StateContext,
        at: i64,
        value: Id,
        log_id: String,
        measured: Option<Measured>,
    ) -> usize {
        let version = self.allocate();
        if self.register {
            context.register(
                version.clone(),
                Version {
                    log_id: log_id.clone(),
                    value,
                    bytes_since_full: 0,
                    records_since_full: 0,
                    measured: measured.map(|m| Measured {
                        bytes: m.bytes,
                        at: 0,
                    }),
                },
            );
        }
        self.mark_inside(context, at);
        let copy = self.made(Made::Copy(at));
        self.made(Made::Object(vec![
            (utf16("kind"), prim_str("full")),
            (utf16("logId"), prim_str(&log_id)),
            (utf16("version"), prim_str(&version)),
            (utf16("value"), Thing::Made(copy)),
        ]))
    }

    /// The payload items a change carries: a `set`'s value, an `append`'s
    /// items.
    fn carried(&mut self, context: &mut StateContext, at: i64, ops: &[StateOp]) -> Vec<i64> {
        let mut out = Vec::new();
        for op in ops {
            match op {
                StateOp::Set { path, .. } => out.extend(self.item_at(context, at, path)),
                StateOp::Append { path, items } => {
                    out.extend(self.appended(context, at, path, items.len()))
                }
                _ => {}
            }
        }
        out
    }

    /// The payload item at a path in a payload item.
    fn item_at(&mut self, context: &mut StateContext, at: i64, path: &[Key]) -> Option<i64> {
        let mut here = at;
        for key in path {
            if here < 0 {
                return None;
            }
            here = match &self.items.items[here as usize] {
                Item::Array { slots, .. } => {
                    let index = match key {
                        Key::Index(n) => *n as u32,
                        Key::Name(name) => text::array_index(name)?,
                    };
                    slots.iter().find(|(i, _)| *i == index)?.1
                }
                Item::Object { entries, .. } => {
                    let Key::Name(name) = key else {
                        return None;
                    };
                    entries.iter().find(|(k, _)| k == name)?.1
                }
                _ => return None,
            };
        }
        let _ = context;
        Some(here)
    }

    /// The payload items an `append` adds to the array at a path.
    fn appended(
        &mut self,
        context: &mut StateContext,
        at: i64,
        path: &[Key],
        count: usize,
    ) -> Vec<i64> {
        let Some(array) = self.item_at(context, at, path) else {
            return Vec::new();
        };
        match &self.items.items[array as usize] {
            Item::Array { len, slots } => {
                let from = *len as usize - count;
                slots
                    .iter()
                    .filter(|(index, _)| *index as usize >= from)
                    .map(|(_, value)| *value)
                    .collect()
            }
            _ => Vec::new(),
        }
    }

    /// A patch's changes, with source references when the context writes
    /// them.
    fn write_ops(&mut self, context: &mut StateContext, at: i64, ops: &[StateOp]) -> Thing {
        let sources = context.top().writes_source_refs && !context.strings.is_empty();
        let mut written = Vec::with_capacity(ops.len());
        for op in ops {
            let path = op.path().iter().map(key_thing).collect::<Vec<_>>();
            let mut path_array = self.made(Made::Array(path.into_iter().map(Some).collect()));
            let mut fields = vec![(utf16("op"), prim_str(op_name(op)))];
            if sources {
                path_array = self.replace_made(context, path_array);
            }
            fields.push((utf16("path"), Thing::Made(path_array)));
            match op {
                StateOp::Set { path, value } => {
                    let thing = match self.item_at(context, at, path) {
                        Some(item) => Thing::Item(item),
                        None => Thing::Value(*value),
                    };
                    let thing = if sources {
                        self.replace(context, thing)
                    } else {
                        thing
                    };
                    fields.push((utf16("value"), thing));
                }
                StateOp::Del { .. } => {}
                StateOp::Append { path, items } => {
                    let appended = self.appended(context, at, path, items.len());
                    let things: Vec<Option<Thing>> =
                        appended.into_iter().map(|i| Some(Thing::Item(i))).collect();
                    let mut array = self.made(Made::Array(things));
                    if sources {
                        array = self.replace_made(context, array);
                    }
                    fields.push((utf16("items"), Thing::Made(array)));
                }
                StateOp::Order { keys, .. } => {
                    let things = keys
                        .iter()
                        .map(|key| Some(Thing::Primitive(Primitive::String(key.clone()))))
                        .collect();
                    let mut array = self.made(Made::Array(things));
                    if sources {
                        array = self.replace_made(context, array);
                    }
                    fields.push((utf16("keys"), Thing::Made(array)));
                }
            }
            written.push(Some(Thing::Made(self.made(Made::Object(fields)))));
        }
        Thing::Made(self.made(Made::Array(written)))
    }

    /// The Workflow SDK's `withSourceRefs` on a value: plain objects and
    /// arrays copied, and long strings a source holds referred to.
    fn replace(&mut self, context: &mut StateContext, thing: Thing) -> Thing {
        match thing {
            Thing::Item(at) if at >= 0 => match self.items.items[at as usize].clone() {
                Item::Primitive(Primitive::String(s)) => {
                    self.replace_string(context, s, Thing::Item(at))
                }
                Item::Array { len, slots } => {
                    let mut things: Vec<Option<Thing>> = vec![None; len as usize];
                    for (index, value) in slots {
                        things[index as usize] = Some(self.replace(context, Thing::Item(value)));
                    }
                    Thing::Made(self.made(Made::Array(things)))
                }
                Item::Object {
                    null_proto: false,
                    entries,
                } => {
                    let fields = entries
                        .into_iter()
                        .map(|(key, value)| (key, self.replace(context, Thing::Item(value))))
                        .collect();
                    Thing::Made(self.made(Made::Object(fields)))
                }
                Item::Object {
                    null_proto: true, ..
                } => {
                    // A null-prototype copy keeps its kind.
                    let copy = self.replace_null(context, at);
                    Thing::Made(copy)
                }
                _ => Thing::Item(at),
            },
            Thing::Primitive(Primitive::String(s)) => {
                self.replace_string(context, s.clone(), Thing::Primitive(Primitive::String(s)))
            }
            Thing::Made(n) => Thing::Made(self.replace_made(context, n)),
            thing => thing,
        }
    }

    fn replace_null(&mut self, context: &mut StateContext, at: i64) -> usize {
        let Item::Object { entries, .. } = self.items.items[at as usize].clone() else {
            unreachable!("a null-prototype object");
        };
        let fields: Vec<(Str, Thing)> = entries
            .into_iter()
            .map(|(key, value)| (key, self.replace(context, Thing::Item(value))))
            .collect();
        let made = self.made(Made::Object(fields));
        self.null_made.insert(made);
        made
    }

    fn replace_made(&mut self, context: &mut StateContext, n: usize) -> usize {
        match self.made[n].clone() {
            Made::Array(things) => {
                let things = things
                    .into_iter()
                    .map(|thing| thing.map(|thing| self.replace(context, thing)))
                    .collect();
                self.made(Made::Array(things))
            }
            Made::Object(fields) => {
                let fields = fields
                    .into_iter()
                    .map(|(key, thing)| (key, self.replace(context, thing)))
                    .collect();
                self.made(Made::Object(fields))
            }
            _ => n,
        }
    }

    fn replace_string(&mut self, context: &mut StateContext, s: Str, unchanged: Thing) -> Thing {
        if s.len() < SOURCE_STRING_MIN {
            return unchanged;
        }
        let Some(at) = context.strings.get(&s).cloned() else {
            return unchanged;
        };
        let path = match self.source_paths.get(&s) {
            Some(&path) => path,
            None => {
                let keys = at
                    .path
                    .iter()
                    .map(|key| {
                        Some(match key {
                            SourceKey::Index(i) => {
                                Thing::Primitive(Primitive::Number(f64::from(*i).to_bits()))
                            }
                            SourceKey::Name(name) => {
                                Thing::Primitive(Primitive::String(name.clone()))
                            }
                        })
                    })
                    .collect();
                let path = self.made(Made::Array(keys));
                self.source_paths.insert(s.clone(), path);
                path
            }
        };
        Thing::Made(self.made(Made::SourceRef {
            id: utf16(&at.id),
            path,
        }))
    }

    fn made(&mut self, made: Made) -> usize {
        self.made.push(made);
        self.made.len() - 1
    }

    fn write_made(&mut self, context: &mut StateContext, n: usize) -> String {
        match self.made[n].clone() {
            Made::Object(fields) => {
                if self.null_made.contains(&n) {
                    let mut text = String::from("[\"null\"");
                    for (key, thing) in fields {
                        text.push(',');
                        write_string(&key, &mut text);
                        text.push(',');
                        text.push_str(&self.flatten(context, thing).to_string());
                    }
                    text.push(']');
                    return text;
                }
                let mut text = String::from("{");
                for (position, (key, thing)) in fields.into_iter().enumerate() {
                    if position > 0 {
                        text.push(',');
                    }
                    write_string(&key, &mut text);
                    text.push(':');
                    text.push_str(&self.flatten(context, thing).to_string());
                }
                text.push('}');
                text
            }
            Made::Array(things) => {
                let len = things.len() as u32;
                let slots: Vec<(u32, Thing)> = things
                    .into_iter()
                    .enumerate()
                    .filter_map(|(index, thing)| thing.map(|thing| (index as u32, thing)))
                    .collect();
                self.write_array(context, len, slots)
            }
            Made::Copy(at) => self.write_item_content(context, at),
            Made::SourceRef { id, path } => {
                let pair = self.made(Made::Array(vec![
                    Some(Thing::Primitive(Primitive::String(id))),
                    Some(Thing::Made(path)),
                ]));
                let pair = self.flatten(context, Thing::Made(pair));
                format!("[\"{STATE_SOURCE_REDUCER}\",{pair}]")
            }
        }
    }

    /// A payload item, unless it is a record a reader read.
    fn write_item(&mut self, context: &mut StateContext, at: i64) -> String {
        self.write_item_content(context, at)
    }

    fn write_item_content(&mut self, context: &mut StateContext, at: i64) -> String {
        match self.items.items[at as usize].clone() {
            Item::Primitive(_) => unreachable!("primitives are written by value"),
            Item::Array { len, slots } => {
                let slots = slots
                    .into_iter()
                    .map(|(i, v)| (i, Thing::Item(v)))
                    .collect();
                self.write_array(context, len, slots)
            }
            Item::Object {
                null_proto,
                entries,
            } => {
                let root = at == self.items.root && self.depth == 1;
                let mut text = String::from(if null_proto { "[\"null\"" } else { "{" });
                let mut position = 0;
                for (key, value) in entries {
                    if root && self.strip_mark && utf16_eq(&key, STATE_REFS_FIELD) {
                        continue;
                    }
                    if null_proto || position > 0 {
                        text.push(',');
                    }
                    write_string(&key, &mut text);
                    text.push(if null_proto { ',' } else { ':' });
                    text.push_str(&self.flatten(context, Thing::Item(value)).to_string());
                    position += 1;
                }
                if root && self.mark && !self.strip_mark {
                    if position > 0 {
                        text.push(',');
                    }
                    write_string(&utf16(STATE_REFS_FIELD), &mut text);
                    text.push(':');
                    let one = self.primitive(Primitive::Number(1f64.to_bits()));
                    text.push_str(&one.to_string());
                }
                text.push(if null_proto { ']' } else { '}' });
                text
            }
            Item::Tagged { tag, parts } => {
                let mut text = String::from("[");
                write_string(&tag, &mut text);
                for part in parts {
                    text.push(',');
                    match part {
                        Part::Ref(value) => {
                            text.push_str(&self.flatten(context, Thing::Item(value)).to_string())
                        }
                        Part::String(s) => write_string(&s, &mut text),
                        Part::Number(n) => text.push_str(&text::js_number(f64::from_bits(n))),
                    }
                }
                text.push(']');
                text
            }
        }
    }

    /// An object of the context. Its own objects are wrapped with their
    /// tokens, unless they are written `levels` deeper than it, or are the
    /// parts of a typed value: only a `Map`'s keys and values and a `Set`'s
    /// members are.
    fn write_value(&mut self, context: &mut StateContext, id: Id, levels: u32) -> String {
        let child = |child: Id| {
            if levels > 0 {
                Thing::Bare(child, levels - 1)
            } else {
                Thing::Value(child)
            }
        };
        match context.arena.get(id).clone() {
            Value::Undefined | Value::Primitive(_) => unreachable!("written by value"),
            Value::Array(items) => {
                let slots = items
                    .iter()
                    .enumerate()
                    .filter_map(|(index, item)| item.map(|item| (index as u32, child(item))))
                    .collect();
                self.write_array(context, items.len() as u32, slots)
            }
            Value::Object {
                null_proto,
                entries,
            } => {
                let mut text = String::from(if null_proto { "[\"null\"" } else { "{" });
                for (position, (key, value)) in entries.iter().enumerate() {
                    if null_proto || position > 0 {
                        text.push(',');
                    }
                    write_string(key, &mut text);
                    text.push(if null_proto { ',' } else { ':' });
                    text.push_str(&self.flatten(context, child(*value)).to_string());
                }
                text.push(if null_proto { ']' } else { '}' });
                text
            }
            Value::Typed { tag, parts } => {
                // A Map's list of entries and the entries are the reducer's,
                // as is a Set's list; anything else a typed value holds is
                // its own.
                let structure = if levels > 0 {
                    levels - 1
                } else if utf16_eq(&tag, "Map") {
                    1
                } else if utf16_eq(&tag, "Set") {
                    0
                } else {
                    u32::MAX
                };
                let mut text = String::from("[");
                write_string(&tag, &mut text);
                for part in parts.iter() {
                    text.push(',');
                    match part {
                        Leaf::Value(value) => text.push_str(
                            &self
                                .flatten(context, Thing::Bare(*value, structure))
                                .to_string(),
                        ),
                        Leaf::String(s) => write_string(s, &mut text),
                        Leaf::Number(n) => text.push_str(&text::js_number(f64::from_bits(*n))),
                    }
                }
                text.push(']');
                text
            }
        }
    }

    /// An array as devalue writes it: dense with holes, or sparse when that
    /// is shorter.
    fn write_array(
        &mut self,
        context: &mut StateContext,
        len: u32,
        slots: Vec<(u32, Thing)>,
    ) -> String {
        let mut text = String::from("[");
        let mut mostly_dense = false;
        let mut next = 0;
        for i in 0..len {
            if i > 0 {
                text.push(',');
            }
            if next < slots.len() && slots[next].0 == i {
                let thing = slots[next].1.clone();
                next += 1;
                text.push_str(&self.flatten(context, thing).to_string());
            } else if mostly_dense {
                text.push_str("-2");
            } else {
                let population = slots.len() as u64;
                let digits = len.to_string().len() as u64;
                let hole_cost = (u64::from(len) - population) * 3;
                let sparse_cost = 4 + digits + population * (digits + 1);
                if hole_cost > sparse_cost {
                    text = format!("[{},{len}", text::SPARSE);
                    for (index, thing) in slots {
                        let at = self.flatten(context, thing);
                        text.push_str(&format!(",{index},{at}"));
                    }
                    break;
                }
                mostly_dense = true;
                text.push_str("-2");
            }
        }
        text.push(']');
        text
    }
}

fn op_name(op: &StateOp) -> &'static str {
    match op {
        StateOp::Set { .. } => "set",
        StateOp::Del { .. } => "del",
        StateOp::Append { .. } => "append",
        StateOp::Order { .. } => "order",
    }
}

fn key_thing(key: &Key) -> Thing {
    match key {
        Key::Index(n) => Thing::Primitive(Primitive::Number(n.to_bits())),
        Key::Name(name) => Thing::Primitive(Primitive::String(name.clone())),
    }
}

fn prim_str(s: &str) -> Thing {
    Thing::Primitive(Primitive::String(utf16(s)))
}

fn item(items: &Items, at: i64) -> Result<&Item, StateError> {
    usize::try_from(at)
        .ok()
        .and_then(|index| items.items.get(index))
        .ok_or_else(|| StateError::invalid("Invalid input"))
}

/// The value of a devalue constant.
fn constant(arena: &mut Arena, at: i64) -> Result<Id, StateError> {
    let number = |n: f64| Value::Primitive(Primitive::Number(text::number_bits(n)));
    Ok(match at {
        text::UNDEFINED => arena.undefined(),
        text::NAN => arena.add(number(f64::NAN)),
        text::POSITIVE_INFINITY => arena.add(number(f64::INFINITY)),
        text::NEGATIVE_INFINITY => arena.add(number(f64::NEG_INFINITY)),
        text::NEGATIVE_ZERO => arena.add(number(-0.0)),
        _ => return Err(StateError::invalid("Invalid input")),
    })
}

/// Whether a node is the value of a devalue constant.
fn constant_is(arena: &Arena, at: i64, node: Id) -> bool {
    let number = |n: f64| matches!(arena.get(node), Value::Primitive(Primitive::Number(bits)) if *bits == text::number_bits(n));
    match at {
        text::UNDEFINED => matches!(arena.get(node), Value::Undefined),
        text::NAN => number(f64::NAN),
        text::POSITIVE_INFINITY => number(f64::INFINITY),
        text::NEGATIVE_INFINITY => number(f64::NEG_INFINITY),
        text::NEGATIVE_ZERO => number(-0.0),
        _ => false,
    }
}

/// `next` rebuilt to reuse the objects of `previous` it equals, at any
/// depth, as the Workflow SDK's `shareState`: array items by position and
/// object entries by key. Unfrozen objects of `next` are updated in place;
/// frozen ones and `previous` are left as they are. An object in `pinned`
/// is never swapped for an earlier one, because something else holds it;
/// its entries are still shared.
fn share_state(
    arena: &mut Arena,
    previous: Id,
    next: Id,
    seen: &mut HashMap<Id, Id>,
    pinned: &HashSet<Id>,
) -> Id {
    if previous == next {
        return previous;
    }
    if !arena.is_object(next) {
        return next;
    }
    if let Some(&done) = seen.get(&next) {
        return done;
    }
    let keep = pinned.contains(&next);
    if arena.is_frozen(next) {
        let kept = if !keep && arena.same(previous, next) {
            previous
        } else {
            next
        };
        seen.insert(next, kept);
        return kept;
    }
    match (arena.get(previous).clone(), arena.get(next).clone()) {
        (Value::Array(old), Value::Array(new)) => {
            if old.iter().any(Option::is_none) || new.iter().any(Option::is_none) {
                return next;
            }
            seen.insert(next, next);
            let mut same = !keep && old.len() == new.len();
            let mut items: Vec<Option<Id>> = new.to_vec();
            for (index, item) in items.iter_mut().enumerate() {
                let (Some(Some(before)), Some(now)) = (old.get(index), *item) else {
                    continue;
                };
                let shared = share_state(arena, *before, now, seen, pinned);
                *item = Some(shared);
                if shared != *before {
                    same = false;
                }
            }
            arena.replace_children(next, Value::Array(items.into()));
            if same {
                seen.insert(next, previous);
                return previous;
            }
            next
        }
        (
            Value::Object {
                null_proto: old_null,
                entries: old,
            },
            Value::Object {
                null_proto,
                entries: new,
            },
        ) if old_null == null_proto => {
            seen.insert(next, next);
            let mut same = !keep
                && old.len() == new.len()
                && old.iter().zip(new.iter()).all(|((a, _), (b, _))| a == b);
            let before_of: HashMap<&Str, Id> = old.iter().map(|(k, v)| (k, *v)).collect();
            let mut entries: Vec<(Str, Id)> = new.to_vec();
            for (key, value) in entries.iter_mut() {
                let Some(before) = before_of.get(key) else {
                    same = false;
                    continue;
                };
                let shared = share_state(arena, *before, *value, seen, pinned);
                *value = shared;
                if shared != *before {
                    same = false;
                }
            }
            arena.replace_children(
                next,
                Value::Object {
                    null_proto,
                    entries: entries.into(),
                },
            );
            if same {
                seen.insert(next, previous);
                return previous;
            }
            next
        }
        _ => {
            if !keep && arena.same(previous, next) {
                previous
            } else {
                next
            }
        }
    }
}

fn string_of(arena: &Arena, id: Id) -> Option<Str> {
    match arena.get(id) {
        Value::Primitive(Primitive::String(s)) => Some(s.clone()),
        _ => None,
    }
}

/// `String(value)` of a record's field, for an error message.
fn display(arena: &Arena, id: Id) -> String {
    match arena.get(id) {
        Value::Undefined => "undefined".into(),
        Value::Primitive(Primitive::String(s)) => String::from_utf16_lossy(s),
        Value::Primitive(Primitive::Number(bits)) => text::js_number(f64::from_bits(*bits)),
        Value::Primitive(Primitive::Bool(b)) => b.to_string(),
        Value::Primitive(Primitive::Null) => "null".into(),
        Value::Primitive(Primitive::BigInt(digits)) => String::from_utf16_lossy(digits),
        Value::Array(_) => String::new(),
        _ => "[object Object]".into(),
    }
}

fn checked_id(id: &str, message: &str) -> Result<(), StateError> {
    let len = id.encode_utf16().count();
    if len == 0 || len > MAX_ID {
        return Err(StateError::invalid(message));
    }
    Ok(())
}

fn checked_id_utf16(id: Option<Str>, message: &str) -> Result<String, StateError> {
    match id {
        Some(id) if !id.is_empty() && id.len() <= MAX_ID => Ok(String::from_utf16_lossy(&id)),
        _ => Err(StateError::invalid(message)),
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    // Payloads are UTF-8 text, which `str::contains` searches far faster
    // than a byte-by-byte comparison of windows.
    match (std::str::from_utf8(haystack), std::str::from_utf8(needle)) {
        (Ok(haystack), Ok(needle)) => haystack.contains(needle),
        _ => haystack
            .windows(needle.len())
            .any(|window| window == needle),
    }
}

/// A devalue payload's top-level items, found without parsing them: enough
/// to add or remove a step input's [`STATE_REFS_FIELD`] in place, as
/// devalue would write the payload with or without it.
struct Outline<'a> {
    text: &'a [u8],
    /// Where each item starts and ends.
    spans: Vec<(usize, usize)>,
    /// The root object's keys and their values, when it is an object of
    /// whole-number references.
    root: Vec<(String, i64)>,
}

impl<'a> Outline<'a> {
    /// The outline of a payload whose root is a plain object of
    /// references, or `None` for any other payload.
    fn of(text: &'a [u8]) -> Option<Self> {
        let spans = item_spans(text)?;
        let &(start, end) = spans.first()?;
        let root: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(&text[start..end]).ok()?;
        // Keys written as they are read, so the root can be written again.
        let plain = |key: &str| {
            !key.is_empty()
                && key
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$')
        };
        let root = root
            .into_iter()
            .map(|(key, value)| Some((key, value.as_i64()?)).filter(|(key, _)| plain(key)))
            .collect::<Option<Vec<_>>>()?;
        // serde_json's map sorts its keys; the order written is the text's.
        let mut root = root;
        sort_by_number(&mut root, |(key, _)| {
            let quoted = serde_json::to_string(key).unwrap_or_default();
            find(&text[start..end], quoted.as_bytes()).map_or(u64::MAX, |at| at as u64)
        });
        Some(Outline { text, spans, root })
    }

    fn item(&self, index: i64) -> Option<&[u8]> {
        let &(start, end) = self.spans.get(usize::try_from(index).ok()?)?;
        Some(&self.text[start..end])
    }

    fn is_envelope(&self) -> bool {
        self.root.iter().any(|(key, _)| key == "args")
            && self
                .root
                .iter()
                .all(|(key, _)| ["args", "closureVars", "thisVal"].contains(&key.as_str()))
    }

    /// The index of the marker's value, when the payload is a marked step
    /// input.
    fn marker(&self) -> Option<i64> {
        if !self.root.iter().any(|(key, _)| key == "args") {
            return None;
        }
        let &(_, at) = self.root.iter().find(|(key, _)| key == STATE_REFS_FIELD)?;
        (self.item(at)? == b"1").then_some(at)
    }

    /// The payload with the marker added, or `None` when it is no step
    /// input. devalue writes the marker's `1` where the payload has one, and
    /// after its last item otherwise.
    fn marked(&self) -> Option<String> {
        if !self.is_envelope() {
            return None;
        }
        let one = (0..self.spans.len() as i64).find(|&at| self.item(at) == Some(b"1"));
        let at = one.unwrap_or(self.spans.len() as i64);
        let (start, end) = self.spans[0];
        let mut out = String::from_utf8_lossy(&self.text[..end - 1]).into_owned();
        if end - start > 2 {
            out.push(',');
        }
        out.push_str(&format!("\"{STATE_REFS_FIELD}\":{at}}}"));
        let (_, last) = *self.spans.last()?;
        out.push_str(&String::from_utf8_lossy(&self.text[end..last]));
        if one.is_none() {
            out.push_str(",1");
        }
        out.push_str(&String::from_utf8_lossy(&self.text[last..]));
        Some(out)
    }

    /// The payload without its marker, or `None` when it has none. The
    /// marker's `1` goes with it when it is the last item and nothing else
    /// refers to it, as devalue writes a `1` first seen there.
    fn unmarked(&self) -> Option<String> {
        let at = self.marker()?;
        let (start, end) = self.spans[0];
        let mut root = String::from("{");
        for (key, value) in self.root.iter().filter(|(key, _)| key != STATE_REFS_FIELD) {
            if root.len() > 1 {
                root.push(',');
            }
            root.push_str(&serde_json::to_string(key).ok()?);
            root.push_str(&format!(":{value}"));
        }
        root.push('}');
        // The root as written, less the marker: the same keys in order.
        let mut out = String::from_utf8_lossy(&self.text[..start]).into_owned();
        out.push_str(&root);
        let drop_last = at as usize == self.spans.len() - 1
            && self.spans.len() > 1
            && references(&self.text[end..], at) == 0;
        let tail_end = if drop_last {
            self.spans[self.spans.len() - 2].1
        } else {
            self.spans.last()?.1
        };
        out.push_str(&String::from_utf8_lossy(&self.text[end..tail_end]));
        out.push_str(&String::from_utf8_lossy(&self.text[self.spans.last()?.1..]));
        Some(out)
    }
}

/// Where each top-level item of a devalue array starts and ends, or `None`
/// when the text is not a JSON array.
fn item_spans(text: &[u8]) -> Option<Vec<(usize, usize)>> {
    if text.first() != Some(&b'[') || text.last() != Some(&b']') {
        return None;
    }
    let mut spans = Vec::new();
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut start = 1;
    for (at, &byte) in text.iter().enumerate().skip(1) {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => depth += 1,
            b']' | b'}' if depth > 0 => depth -= 1,
            b',' | b']' if depth == 0 => {
                if at == start {
                    return None;
                }
                spans.push((start, at));
                start = at + 1;
                if byte == b']' {
                    return (at == text.len() - 1).then_some(spans);
                }
            }
            b' ' | b'\n' | b'\r' | b'\t' => return None,
            _ => {}
        }
    }
    None
}

/// How many whole numbers equal to `index` the containers among `items`
/// hold outside strings: the references to item `index`, and possibly
/// numbers that only look like one, such as a sparse array's length.
fn references(items: &[u8], index: i64) -> usize {
    let wanted = index.to_string();
    let mut count = 0;
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut at = 0;
    while at < items.len() {
        let byte = items[at];
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            at += 1;
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => depth += 1,
            b']' | b'}' => depth = depth.saturating_sub(1),
            b'-' | b'0'..=b'9' if depth > 0 => {
                let end = items[at..]
                    .iter()
                    .position(|byte| {
                        !matches!(byte, b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                    })
                    .map_or(items.len(), |len| at + len);
                if &items[at..end] == wanted.as_bytes() {
                    count += 1;
                }
                at = end;
                continue;
            }
            _ => {}
        }
        at += 1;
    }
    count
}

/// Where `needle` first occurs in `haystack`.
fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// Whether a payload is a step invocation `{ args, closureVars?, thisVal? }`,
/// which a workflow that reads state records marks.
fn envelope(items: &Items) -> bool {
    if items.root != 0 {
        return false;
    }
    let Some(Item::Object {
        null_proto: false,
        entries,
    }) = items.items.first()
    else {
        return false;
    };
    entries.iter().any(|(key, _)| utf16_eq(key, "args"))
        && entries.iter().all(|(key, _)| {
            ["args", "closureVars", "thisVal"]
                .iter()
                .any(|name| utf16_eq(key, name))
        })
}

/// Whether a payload is a step invocation marked with [`STATE_REFS_FIELD`].
fn marked(items: &Items) -> bool {
    let Some(Item::Object { entries, .. }) = items.items.first() else {
        return false;
    };
    items.root == 0
        && entries.iter().any(|(key, _)| utf16_eq(key, "args"))
        && entries.iter().any(|(key, value)| {
            utf16_eq(key, STATE_REFS_FIELD)
                && matches!(
                    usize::try_from(*value).ok().and_then(|at| items.items.get(at)),
                    Some(Item::Primitive(Primitive::Number(bits))) if f64::from_bits(*bits) == 1.0
                )
        })
}

/// The `FROZEN_TAG` type as devalue writes it.
const FROZEN_TAG_TEXT: &str = concat!("\"", "Frozen", "\"");

/// Removes the [`FROZEN_TAG`] wrappers of a payload's items: what referred
/// to a wrapper refers to the value it wraps. Returns the values wrapped,
/// with the tokens they were wrapped with, or `None` when the payload has
/// no wrapper.
fn unwrap_frozen(items: &mut Items) -> Option<Marks> {
    let wrapped = |items: &Items, at: i64| -> Option<(i64, Option<Str>)> {
        match items.items.get(usize::try_from(at).ok()?)? {
            Item::Tagged { tag, parts } if utf16_eq(tag, FROZEN_TAG) => match parts.as_slice() {
                [Part::Ref(inner)] => Some((*inner, None)),
                [Part::Ref(inner), Part::String(token)] => Some((*inner, Some(token.clone()))),
                _ => None,
            },
            _ => None,
        }
    };
    let mut targets: HashMap<i64, i64> = HashMap::new();
    let mut tokens: HashMap<i64, Str> = HashMap::new();
    let mut frozen = HashSet::new();
    for at in 0..items.items.len() as i64 {
        let mut inner = at;
        let mut token = None;
        let mut untokened = false;
        // A wrapper of a wrapper marks the same value; a loop marks none.
        for _ in 0..=items.items.len() {
            match wrapped(items, inner) {
                Some((next, next_token)) => {
                    inner = next;
                    untokened |= next_token.is_none();
                    token = token.or(next_token);
                }
                None => break,
            }
        }
        if inner != at {
            targets.insert(at, inner);
            if let Some(token) = token {
                tokens.entry(inner).or_insert(token);
            }
            if untokened {
                frozen.insert(inner);
            }
        }
    }
    if targets.is_empty() {
        return None;
    }
    let resolve = |at: &mut i64| {
        if let Some(inner) = targets.get(at) {
            *at = *inner;
        }
    };
    resolve(&mut items.root);
    for item in &mut items.items {
        match item {
            Item::Array { slots, .. } => slots.iter_mut().for_each(|(_, value)| resolve(value)),
            Item::Object { entries, .. } => {
                entries.iter_mut().for_each(|(_, value)| resolve(value))
            }
            Item::Tagged { parts, .. } => {
                for part in parts {
                    if let Part::Ref(value) = part {
                        resolve(value);
                    }
                }
            }
            Item::Primitive(_) => {}
        }
    }
    let mut marked: Vec<i64> = targets.into_values().collect();
    marked.sort_unstable();
    marked.dedup();
    let mut tokens: Vec<(i64, Str)> = tokens.into_iter().collect();
    sort_by_number(&mut tokens, |(at, _)| *at as u64);
    Some(Marks {
        targets: marked,
        tokens,
        frozen,
    })
}

/// The payload items a tracked value may be found in: the frozen values
/// and what they hold, within a step input's arguments or anywhere in a
/// step output, without looking into values other reducers wrote.
fn zone(items: &Items, envelope: bool, frozen: &[i64]) -> Vec<bool> {
    let within = reach(items, zone_roots(items, envelope));
    let marked = reach(items, frozen.to_vec());
    within.iter().zip(marked).map(|(&a, b)| a && b).collect()
}

/// Where tracked values may be: a step input's arguments, or a step
/// output's root.
fn zone_roots(items: &Items, envelope: bool) -> Vec<i64> {
    if !envelope {
        return vec![items.root];
    }
    let Some(Item::Object { entries, .. }) = items.items.first() else {
        return Vec::new();
    };
    let args = entries
        .iter()
        .find(|(key, _)| utf16_eq(key, "args"))
        .map(|(_, value)| *value);
    match args
        .and_then(|args| usize::try_from(args).ok())
        .and_then(|at| items.items.get(at))
    {
        Some(Item::Array { slots, .. }) => slots.iter().map(|(_, value)| *value).collect(),
        _ => Vec::new(),
    }
}

/// The items reachable from `roots` through plain objects, arrays and the
/// keys and values of `Map`s and `Set`s.
fn reach(items: &Items, roots: Vec<i64>) -> Vec<bool> {
    let mut zone = vec![false; items.items.len()];
    let mut stack = roots;
    while let Some(at) = stack.pop() {
        let Ok(index) = usize::try_from(at) else {
            continue;
        };
        if index >= zone.len() || zone[index] {
            continue;
        }
        zone[index] = true;
        match &items.items[index] {
            Item::Array { slots, .. } => stack.extend(slots.iter().map(|(_, v)| *v)),
            Item::Object { entries, .. } => stack.extend(entries.iter().map(|(_, v)| *v)),
            // A `Map`'s entries and a `Set`'s values are arrays the reducer
            // makes, never state; the keys and values they hold may be.
            Item::Tagged { tag, parts } if utf16_eq(tag, "Map") || utf16_eq(tag, "Set") => {
                let map = utf16_eq(tag, "Map");
                for part in parts {
                    let Part::Ref(list) = part else { continue };
                    let Some(Item::Array { slots, .. }) = usize::try_from(*list)
                        .ok()
                        .and_then(|at| items.items.get(at))
                    else {
                        continue;
                    };
                    for (_, value) in slots {
                        if !map {
                            stack.push(*value);
                            continue;
                        }
                        if let Some(Item::Array { slots, .. }) = usize::try_from(*value)
                            .ok()
                            .and_then(|at| items.items.get(at))
                        {
                            stack.extend(slots.iter().map(|(_, v)| *v));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    zone
}

#[cfg(test)]
mod tests;
