//! The World conformance suite: the World vectors of `spec/vectors/world`
//! and `spec/vectors/world-local`, played against a [`World`] through its
//! namespaces, as go-workflow's `workflowtest.WorldVectors` plays them. A
//! World crate runs it from its own tests:
//!
//! ```ignore
//! use workflow::worlds::conformance::{Divergences, Vectors, world_vectors};
//!
//! #[tokio::test]
//! async fn my_world_conforms() {
//!     let Some(vectors) = Vectors::locate().unwrap() else {
//!         eprintln!("no World vectors: set WORLD_VECTORS to a checkout's spec/vectors");
//!         return;
//!     };
//!     world_vectors(&vectors, &Divergences::new(), |clock| async move {
//!         MyWorld::open_with_clock(clock).await
//!     })
//!     .await
//!     .unwrap();
//! }
//! ```
//!
//! Each vector is a script of World calls, each made at the time its entry
//! names, with the answer the reference World gave. Each vector gets a new
//! World from the caller's factory, with a [`Clock`] that reads each call's
//! time, which the World decides its calls by. The World is closed after
//! its vector.
//!
//! A World passes a call when its answer holds what the vector's does,
//! where a field one leaves out equals the other's default (`null`,
//! `false`, empty), leaving out what each World writes its own way: error
//! messages, page cursors, `maxEvents`, `allocated`, a `hook_received`'s
//! `resumeId` and the `lockTick` a World that runs lock ticks names. Wait
//! IDs are compared as the reference writes them, `{runId}:{correlationId}`.
//! A call that pages with a cursor of the vector's pages with the World's
//! cursor from the same answer.
//!
//! A vector stops at its first call that differs, which fails it, or that
//! [`Divergences`] lists, which fails it only when the World answers that
//! call as the vector does.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, SystemTime};

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::worlds::{Clock, World, WorldCall};

/// The environment variable that names the directory of the World
/// vectors, a checkout's `spec/vectors`.
pub const VECTORS_ENV: &str = "WORLD_VECTORS";

/// The World vectors.
#[derive(Clone, Debug)]
pub struct Vectors {
    vectors: Vec<Vector>,
}

#[derive(Clone, Debug, Deserialize)]
struct Vector {
    name: String,
    #[serde(default)]
    kind: String,
    script: Vec<Entry>,
}

#[derive(Clone, Debug, Deserialize)]
struct Entry {
    now: i64,
    call: Value,
    result: Value,
}

impl Vectors {
    /// Reads the vectors of `dir`, a checkout's `spec/vectors`: those of
    /// its `world` and `world-local` directories.
    pub fn load(dir: impl AsRef<Path>) -> std::io::Result<Self> {
        let mut vectors = Vec::new();
        for kind in ["world", "world-local"] {
            let mut files: Vec<PathBuf> = match std::fs::read_dir(dir.as_ref().join(kind)) {
                Ok(entries) => entries
                    .map(|entry| entry.map(|entry| entry.path()))
                    .collect::<Result<_, _>>()?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            files.retain(|file| file.extension().is_some_and(|ext| ext == "json"));
            files.sort();
            for file in files {
                let text = std::fs::read_to_string(&file)?;
                let vector: Vector = serde_json::from_str(&text).map_err(|error| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("{}: {error}", file.display()),
                    )
                })?;
                if vector.kind.is_empty() || vector.kind == "world" {
                    vectors.push(vector);
                }
            }
        }
        Ok(Vectors { vectors })
    }

    /// Reads the vectors of the directory [`VECTORS_ENV`] names, or else of
    /// the `spec/vectors` of the workflow-sdk-native checkout that holds
    /// the working directory, or one beside it or one of its parents.
    /// `None` when there is none.
    pub fn locate() -> std::io::Result<Option<Self>> {
        match locate_dir() {
            Some(dir) => Self::load(dir).map(Some),
            None => Ok(None),
        }
    }

    /// The vectors' names.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.vectors.iter().map(|vector| vector.name.as_str())
    }

    /// How many vectors there are.
    pub fn len(&self) -> usize {
        self.vectors.len()
    }

    /// Reports whether there are no vectors.
    pub fn is_empty(&self) -> bool {
        self.vectors.is_empty()
    }
}

/// The directory [`Vectors::locate`] reads.
fn locate_dir() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os(VECTORS_ENV).filter(|dir| !dir.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    let mut dir = std::env::current_dir().ok()?;
    loop {
        for candidate in [
            dir.join("spec").join("vectors"),
            dir.join("workflow-sdk-native").join("spec").join("vectors"),
        ] {
            if candidate.join("world").is_dir() {
                return Some(candidate);
            }
        }
        if !dir.pop() {
            return None;
        }
    }
}

/// The calls a World answers otherwise than the vectors, by vector name and
/// the call's index in its script, with why.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Divergences {
    calls: BTreeMap<String, BTreeMap<usize, String>>,
}

impl Divergences {
    /// No divergences.
    pub fn new() -> Self {
        Self::default()
    }

    /// Lists call `index` of the vector `vector` as answered otherwise, for
    /// `reason`.
    pub fn call(
        mut self,
        vector: impl Into<String>,
        index: usize,
        reason: impl Into<String>,
    ) -> Self {
        self.calls
            .entry(vector.into())
            .or_default()
            .insert(index, reason.into());
        self
    }

    fn reason(&self, vector: &str, index: usize) -> Option<&str> {
        self.calls.get(vector)?.get(&index).map(String::as_str)
    }
}

/// The vectors a World failed, each with why.
#[derive(Clone, PartialEq, Eq)]
pub struct Failures {
    /// One message per failed vector or stale divergence.
    pub messages: Vec<String>,
}

impl fmt::Display for Failures {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} World vector failure(s):\n\n{}",
            self.messages.len(),
            self.messages.join("\n\n")
        )
    }
}

// Debug reads as Display, so a test's `unwrap` prints the failures.
impl fmt::Debug for Failures {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl std::error::Error for Failures {}

/// Plays every vector against a new World from `new_world`, which gets the
/// clock the World must decide its calls by, and returns how many vectors
/// it played, or the failures. See the [module](self) for what passes.
pub async fn world_vectors<W, F, Fut>(
    vectors: &Vectors,
    divergences: &Divergences,
    mut new_world: F,
) -> Result<usize, Failures>
where
    W: World,
    F: FnMut(Clock) -> Fut,
    Fut: Future<Output = W>,
{
    let mut messages = Vec::new();
    for vector in &vectors.vectors {
        let millis = Arc::new(AtomicI64::new(0));
        let clock = Clock::from_fn({
            let millis = millis.clone();
            move || at(millis.load(Ordering::SeqCst))
        });
        let world = new_world(clock).await;
        if let Err(message) = play(&world, vector, divergences, &millis).await {
            messages.push(format!("{}: {message}", vector.name));
        }
        if let Err(error) = world.close().await {
            messages.push(format!(
                "{}: closing the World: {}",
                vector.name, error.message
            ));
        }
    }
    for name in divergences.calls.keys() {
        if !vectors.vectors.iter().any(|vector| vector.name == *name) {
            messages.push(format!("no World vector is named {name:?}"));
        }
    }
    if messages.is_empty() {
        Ok(vectors.vectors.len())
    } else {
        Err(Failures { messages })
    }
}

/// Plays a vector's script.
async fn play(
    world: &dyn World,
    vector: &Vector,
    divergences: &Divergences,
    millis: &AtomicI64,
) -> Result<(), String> {
    // The World's cursor for each the vector's answers hold, which later
    // calls page with.
    let mut cursors = HashMap::new();
    for (index, entry) in vector.script.iter().enumerate() {
        millis.store(entry.now, Ordering::SeqCst);
        let call: WorldCall = serde_json::from_value(with_world_cursors(&entry.call, &cursors))
            .map_err(|error| format!("[{index}] reading the call: {error}"))?;
        let answer = match super::dispatch::call(world, call).await {
            Ok(result) => serde_json::to_value(result).map(|ok| json_object("ok", ok)),
            Err(error) => serde_json::to_value(error).map(|err| json_object("err", err)),
        }
        .map_err(|error| format!("[{index}] writing the answer: {error}"))?;
        match_cursors(&entry.result, &answer, &mut cursors);
        let (want, got) = (normalize(&entry.result), normalize(&answer));
        let differs = diff(&want, &got, String::new()).err();
        if let Some(reason) = divergences.reason(&vector.name, index) {
            if differs.is_none() {
                return Err(format!(
                    "[{index}] is listed as diverging ({reason}) but answers as the vector does"
                ));
            }
            return Ok(());
        }
        if let Some(path) = differs {
            return Err(format!(
                "[{index}] {path} differs\nwant: {want}\ngot:  {got}"
            ));
        }
    }
    Ok(())
}

/// The time `millis` Unix milliseconds name.
fn at(millis: i64) -> SystemTime {
    if millis >= 0 {
        SystemTime::UNIX_EPOCH + Duration::from_millis(millis as u64)
    } else {
        SystemTime::UNIX_EPOCH - Duration::from_millis(millis.unsigned_abs())
    }
}

fn json_object(key: &str, value: Value) -> Value {
    let mut object = Map::new();
    object.insert(key.to_owned(), value);
    Value::Object(object)
}

/// Records in `cursors` the World's cursor, in `got`, for each cursor the
/// vector's answer, `want`, holds at the same place.
fn match_cursors(want: &Value, got: &Value, cursors: &mut HashMap<String, String>) {
    match (want, got) {
        (Value::Object(want), Value::Object(got)) => {
            for (name, item) in want {
                match (name.as_str(), item, got.get(name)) {
                    ("cursor", Value::String(from), Some(Value::String(to))) => {
                        cursors.insert(from.clone(), to.clone());
                    }
                    (_, item, Some(other)) => match_cursors(item, other, cursors),
                    _ => {}
                }
            }
        }
        (Value::Array(want), Value::Array(got)) => {
            for (item, other) in want.iter().zip(got) {
                match_cursors(item, other, cursors);
            }
        }
        _ => {}
    }
}

/// A vector's call with each cursor it pages with replaced by the World's.
fn with_world_cursors(value: &Value, cursors: &HashMap<String, String>) -> Value {
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(name, item)| {
                    let item = match (name.as_str(), item) {
                        ("cursor", Value::String(cursor)) if cursors.contains_key(cursor) => {
                            Value::String(cursors[cursor].clone())
                        }
                        _ => with_world_cursors(item, cursors),
                    };
                    (name.clone(), item)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| with_world_cursors(item, cursors))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// `value` without what each World writes its own way, with wait IDs
/// written as the reference writes them.
fn normalize(value: &Value) -> Value {
    match value {
        Value::Object(fields) => {
            let mut normalized: Map<String, Value> = fields
                .iter()
                .filter(|(name, _)| {
                    !matches!(
                        name.as_str(),
                        "message" | "cursor" | "maxEvents" | "allocated" | "resumeId" | "lockTick"
                    )
                })
                .map(|(name, item)| (name.clone(), normalize(item)))
                .collect();
            if let (Some(Value::String(wait_id)), Some(Value::String(run_id))) =
                (normalized.get("waitId"), normalized.get("runId"))
                && !run_id.is_empty()
                && let Some(rest) = wait_id.strip_prefix(&format!("{run_id}-"))
            {
                let wait_id = format!("{run_id}:{rest}");
                normalized.insert("waitId".into(), Value::String(wait_id));
            }
            Value::Object(normalized)
        }
        Value::Array(items) => Value::Array(items.iter().map(normalize).collect()),
        other => other.clone(),
    }
}

/// Reports where `got` differs from `want`, other than in fields one of
/// them leaves out and the other holds at its default.
fn diff(want: &Value, got: &Value, path: String) -> Result<(), String> {
    match (want, got) {
        (Value::Object(want), Value::Object(got)) => {
            for (key, item) in want {
                let at = format!("{path}.{key}");
                match got.get(key) {
                    Some(other) => diff(item, other, at)?,
                    None if is_default(item) => {}
                    None => return Err(at),
                }
            }
            match got
                .iter()
                .find(|(key, item)| !want.contains_key(*key) && !is_default(item))
            {
                Some((key, _)) => Err(format!("{path}.{key}")),
                None => Ok(()),
            }
        }
        (Value::Array(want), Value::Array(got)) if want.len() == got.len() => want
            .iter()
            .zip(got)
            .enumerate()
            .try_for_each(|(i, (item, other))| diff(item, other, format!("{path}[{i}]"))),
        _ if want == got => Ok(()),
        _ => Err(if path.is_empty() { ".".into() } else { path }),
    }
}

fn is_default(value: &Value) -> bool {
    match value {
        Value::Null | Value::Bool(false) => true,
        Value::Object(map) => map.is_empty(),
        Value::Array(list) => list.is_empty(),
        Value::String(text) => text.is_empty(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn answers_differ_only_in_what_worlds_write_their_own_way() {
        let want =
            json!({"ok": {"runId": "wrun_1", "waitId": "wrun_1:c", "cursor": "a", "flag": false}});
        let got =
            json!({"ok": {"runId": "wrun_1", "waitId": "wrun_1-c", "cursor": "b", "maxEvents": 9}});
        assert_eq!(
            diff(&normalize(&want), &normalize(&got), String::new()),
            Ok(())
        );
        let other = json!({"ok": {"runId": "wrun_2"}});
        assert_eq!(
            diff(&normalize(&want), &normalize(&other), String::new()),
            Err(".ok.runId".into())
        );
    }

    #[test]
    fn a_call_pages_with_the_worlds_cursor() {
        let mut cursors = HashMap::new();
        match_cursors(
            &json!({"ok": {"cursor": "vector-cursor", "data": []}}),
            &json!({"ok": {"cursor": "key:evnt_1", "data": []}}),
            &mut cursors,
        );
        let call = with_world_cursors(
            &json!({"pagination": {"cursor": "vector-cursor"}}),
            &cursors,
        );
        assert_eq!(call, json!({"pagination": {"cursor": "key:evnt_1"}}));
    }

    #[test]
    fn the_vectors_of_this_checkout_load() {
        let vectors =
            Vectors::load(concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors")).unwrap();
        assert!(vectors.len() > 40, "{}", vectors.len());
        assert!(vectors.names().all(|name| !name.is_empty()));
    }
}
