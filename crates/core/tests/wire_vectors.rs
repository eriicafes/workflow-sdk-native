//! The wire vectors in `spec/vectors/wire`: messages of each worker
//! protocol and call session type in JSON and in the CBOR the core writes,
//! which every binding decodes and encodes back byte for byte. They are
//! drawn from the delivery and World vectors, and from call sessions
//! deciding the World vectors' writes, keeping one message of each shape.
//!
//! Run with `UPDATE_VECTORS=1` to rewrite them after changing a wire type.

#[allow(dead_code)]
mod memory_world;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use workflow_sdk_rs_core::protocol::cbor;
use workflow_sdk_rs_core::protocol::client::{ClientCall, ClientResult};
use workflow_sdk_rs_core::protocol::rules::RulesCall;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::transactions::{
    CallNext, CallStart, TransactionAnswer, TransactionsOptions,
};
use workflow_sdk_rs_core::protocol::worker::{
    Command, CommandReply, DeliveryStart, Feed, Host, StepCommand, Turn,
};
use workflow_sdk_rs_core::protocol::world::{WorldCall, WorldError, WorldResult};
use workflow_sdk_rs_core::session::CallSession;

use memory_world::MemoryWorld;

/// How deep a message's keys tell its shape.
const SHAPE_DEPTH: usize = 4;

const VECTORS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors");

#[test]
fn wire_vectors_are_current() {
    let mut wire = Wire::default();
    for path in vector_files("delivery") {
        let vector = read(&path);
        // A binding's host declares its World's capabilities from its
        // `Capabilities`, so they go on the wire in that type's order.
        let mut host: Host = serde_json::from_value(vector["host"].clone()).unwrap();
        host.capabilities = host
            .capabilities
            .map(|declared| declared.capabilities().clone().into());
        wire.keep(&host);
        wire.add::<DeliveryStart>(&vector["start"]);
        for entry in vector["script"].as_array().unwrap() {
            if let Some(turn) = entry.get("turn") {
                wire.add::<Turn>(turn);
            }
            if let Some(feed) = entry.get("feed") {
                wire.add::<Feed>(feed);
            }
            if let Some(command) = entry.get("command") {
                wire.add::<Command>(command);
            }
            if let Some(command) = entry.get("stepCommand") {
                wire.add::<StepCommand>(command);
            }
            if let Some(reply) = entry.get("reply") {
                wire.add::<CommandReply>(reply);
            }
        }
    }
    for dir in ["world", "world-local", "world-client"] {
        for path in vector_files(dir) {
            let vector = read(&path);
            let mut store = MemoryWorld::default();
            for entry in vector["script"].as_array().unwrap() {
                let client = entry.get("client").is_some();
                if let Some(call) = entry.get("client") {
                    wire.add::<ClientCall>(call);
                }
                if let Some(call) = entry.get("call") {
                    wire.add::<WorldCall>(call);
                    let now: Timestamp = serde_json::from_value(entry["now"].clone()).unwrap();
                    let call: WorldCall = serde_json::from_value(call.clone()).unwrap();
                    if !wire.decide(&mut store, now, &call) {
                        let _ = store.call(now, call);
                    }
                }
                if let Some(ok) = entry["result"].get("ok") {
                    if client {
                        wire.add::<ClientResult>(ok);
                    } else {
                        wire.add::<WorldResult>(ok);
                    }
                }
                if let Some(err) = entry["result"].get("err") {
                    wire.add::<WorldError>(err);
                }
            }
        }
    }

    let dir = format!("{VECTORS}/wire");
    let update = std::env::var_os("UPDATE_VECTORS").is_some();
    if update {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path
                .extension()
                .is_some_and(|extension| extension == "json")
            {
                fs::remove_file(path).unwrap();
            }
        }
    }
    for (name, messages) in &wire.messages {
        // One message a line.
        let lines: Vec<String> = messages
            .iter()
            .map(|message| format!("    {}", serde_json::to_string(message).unwrap()))
            .collect();
        let text = format!(
            "{{\n  \"name\": \"{name} messages\",\n  \"source\": \"crates/core/tests/wire_vectors.rs\",\n  \"kind\": \"wire\",\n  \"type\": \"{name}\",\n  \"messages\": [\n{}\n  ]\n}}\n",
            lines.join(",\n")
        );
        let path = format!("{dir}/{}.json", kebab(name));
        if update {
            fs::write(&path, &text).unwrap();
        }
        assert!(
            fs::read_to_string(&path).unwrap_or_default() == text,
            "{path} is stale: run UPDATE_VECTORS=1 cargo test -p workflow-sdk-rs-core --test wire_vectors"
        );
    }
}

/// The messages kept, by type: each one's JSON and CBOR in hex.
#[derive(Default)]
struct Wire {
    messages: BTreeMap<&'static str, Vec<Value>>,
    shapes: BTreeSet<(&'static str, String)>,
}

impl Wire {
    /// Keeps a message of type `T` when no message kept has its shape.
    fn add<T: Serialize + DeserializeOwned>(&mut self, value: &Value) {
        let decoded: T = serde_json::from_value(value.clone())
            .unwrap_or_else(|error| panic!("{}: {error}\n{value:#}", short_name::<T>()));
        self.keep(&decoded);
    }

    fn keep<T: Serialize>(&mut self, value: &T) {
        let name = short_name::<T>();
        let canonical = serde_json::to_value(value).unwrap();
        let mut paths = BTreeSet::new();
        shape(&canonical, String::new(), &mut paths);
        let shape = paths.into_iter().collect::<Vec<_>>().join(" ");
        if !self.shapes.insert((name, shape)) {
            return;
        }
        let mut cbor = Vec::new();
        cbor::write(&mut cbor, value).unwrap();
        self.messages
            .entry(name)
            .or_default()
            .push(json!({"json": canonical, "cbor": hex::encode(cbor)}));
    }

    /// Plays a write the core decides on the store in a call session,
    /// keeping the session's messages. Returns whether it played it.
    fn decide(&mut self, store: &mut MemoryWorld, now: Timestamp, call: &WorldCall) -> bool {
        let call = match call {
            WorldCall::EventsCreate(input) => RulesCall::EventsCreate(input.clone()),
            WorldCall::EventsCreateBatch(input) => RulesCall::EventsCreateBatch(input.clone()),
            _ => return false,
        };
        let start = CallStart {
            protocol_version: workflow_sdk_rs_core::PROTOCOL_VERSION,
            call,
            now,
            transactions: TransactionsOptions {
                tag: None,
                limits: store.limits.clone(),
            },
        };
        self.keep(&start);
        let mut session = CallSession::start(start);
        loop {
            let next = session.next();
            self.keep(&next);
            let answer = match next {
                CallNext::Read { lookups } => TransactionAnswer::Matches {
                    matches: lookups.iter().map(|lookup| store.read(lookup)).collect(),
                },
                CallNext::Commit { changes } => store.commit_store(changes),
                CallNext::Done { .. } => return true,
            };
            self.keep(&answer);
            session.send(answer).unwrap();
        }
    }
}

/// Records the paths of a JSON value's keys down to `SHAPE_DEPTH` levels,
/// with the tags that name a union's variant, which together are its shape.
fn shape(value: &Value, path: String, paths: &mut BTreeSet<String>) {
    if path.matches('.').count() >= SHAPE_DEPTH {
        return;
    }
    match value {
        Value::Object(map) => {
            for (key, item) in map {
                let mut at = format!("{path}.{key}");
                if let ("type" | "method" | "eventType", Value::String(tag)) = (key.as_str(), item)
                {
                    at = format!("{at}={tag}");
                }
                paths.insert(at.clone());
                shape(item, at, paths);
            }
        }
        Value::Array(list) => {
            for item in list {
                shape(item, format!("{path}[]"), paths);
            }
        }
        _ => {}
    }
}

fn vector_files(dir: &str) -> Vec<std::path::PathBuf> {
    let mut files: Vec<_> = fs::read_dir(format!("{VECTORS}/{dir}"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    files.sort();
    files
}

fn read(path: &std::path::Path) -> Value {
    serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
}

fn short_name<T>() -> &'static str {
    let name = std::any::type_name::<T>();
    name.rsplit("::").next().unwrap()
}

/// Returns a type name in kebab case, its file's name.
fn kebab(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_uppercase() && i > 0 {
            out.push('-');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

/// The read vectors in `spec/vectors/wire-read`: messages in the shapes a
/// Workflow SDK World hands its host, as `cbor-x` writes them, and what the
/// core reads them as. Times are tag 1 times, as `cbor-x` writes a `Date`,
/// or tag 0 RFC 3339 times, as World Remote writes them; event data is under
/// `eventData`; capabilities are declared as the World declares them. Only
/// the core reads them: a binding hands them over as they are.
#[test]
fn read_vectors_are_current() {
    use ciborium::Value as Cbor;
    use workflow_sdk_rs_core::protocol::entities::Run;
    use workflow_sdk_rs_core::protocol::event::Event;
    use workflow_sdk_rs_core::protocol::world::{Capabilities, EventResult};

    /// A CBOR map with text keys.
    fn map(entries: Vec<(&str, Cbor)>) -> Cbor {
        Cbor::Map(
            entries
                .into_iter()
                .map(|(key, value)| (Cbor::Text(key.into()), value))
                .collect(),
        )
    }
    fn text(value: &str) -> Cbor {
        Cbor::Text(value.into())
    }
    /// A `Date` as `cbor-x` writes it: whole seconds as an integer,
    /// otherwise a float of seconds.
    fn date(millis: i64) -> Cbor {
        let seconds = if millis % 1000 == 0 {
            Cbor::Integer((millis / 1000).into())
        } else {
            Cbor::Float(millis as f64 / 1000.0)
        };
        Cbor::Tag(1, Box::new(seconds))
    }
    /// A time as World Remote writes it.
    fn rfc3339(text: &str) -> Cbor {
        Cbor::Tag(0, Box::new(Cbor::Text(text.into())))
    }

    const RUN: &str = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
    let run = || {
        vec![
            ("runId", text(RUN)),
            ("status", text("running")),
            ("deploymentId", text("dpl_a")),
            ("workflowName", text("order")),
            ("specVersion", Cbor::Integer(9.into())),
            ("input", Cbor::Bytes(b"devl[[1],100]".to_vec())),
            (
                "executionContext",
                map(vec![("workflowCoreVersion", text("5.13.2"))]),
            ),
            ("createdAt", date(1_742_984_105_000)),
            ("updatedAt", date(1_742_984_105_076)),
            ("startedAt", date(1_742_984_105_076)),
        ]
    };
    let step_completed = map(vec![
        ("runId", text(RUN)),
        ("eventId", text("evnt_00000000000000000000000004")),
        ("eventType", text("step_completed")),
        ("correlationId", text("step_01JQ8Z5K3M6G4WXDR51YHYTE1C")),
        (
            "eventData",
            map(vec![
                ("stepName", text("charge")),
                ("result", Cbor::Bytes(b"devl[7]".to_vec())),
            ]),
        ),
        ("createdAt", date(1_742_984_106_250)),
        ("specVersion", Cbor::Integer(9.into())),
    ]);
    let wait_created = map(vec![
        ("runId", text(RUN)),
        ("eventId", text("evnt_00000000000000000000000005")),
        ("eventType", text("wait_created")),
        ("correlationId", text("wait_01JQ8Z5K3M6G4WXDR51YHYTE1D")),
        (
            "eventData",
            map(vec![("resumeAt", date(1_742_987_705_076))]),
        ),
        ("createdAt", rfc3339("2025-03-26T10:15:06.250123456Z")),
        ("specVersion", Cbor::Integer(9.into())),
    ]);
    let cases: Vec<(&str, &str, Cbor)> = vec![
        (
            "Run",
            "a run with Date times, one of whole seconds",
            map(run()),
        ),
        (
            "Event",
            "an event with its data under eventData and a Date time",
            step_completed.clone(),
        ),
        (
            "Event",
            "an event with a Date in its data, and a World Remote time",
            wait_created,
        ),
        (
            "EventResult",
            "an appended event with the run it started",
            map(vec![("event", step_completed), ("run", map(run()))]),
        ),
        (
            "EventResult",
            "a run_started of a running run, answered with the run alone",
            map(vec![
                ("run", map(run())),
                ("maxEvents", Cbor::Integer(25_000.into())),
            ]),
        ),
        (
            "Capabilities",
            "capabilities as a World declares them: unknown keys and malformed ones read as unset",
            map(vec![
                ("inBandFence", Cbor::Bool(true)),
                ("hookRetention", map(vec![("active", Cbor::Bool(true))])),
                ("atomicStartHook", Cbor::Bool(true)),
                ("locks", text("yes")),
                ("consumedThrough", Cbor::Bool(false)),
                ("invoke", Cbor::Bool(true)),
                (
                    "experimental_queueHold",
                    map(vec![("active", Cbor::Bool(true))]),
                ),
            ]),
        ),
    ];

    let mut lines = Vec::new();
    for (name, note, value) in cases {
        let mut bytes = Vec::new();
        ciborium::into_writer(&value, &mut bytes).unwrap();
        let read = match name {
            "Run" => serde_json::to_value(cbor::from_slice::<Run>(&bytes).unwrap()),
            "Event" => serde_json::to_value(cbor::from_slice::<Event>(&bytes).unwrap()),
            "EventResult" => serde_json::to_value(cbor::from_slice::<EventResult>(&bytes).unwrap()),
            "Capabilities" => {
                serde_json::to_value(cbor::from_slice::<Capabilities>(&bytes).unwrap())
            }
            _ => unreachable!("{name} has no read vector"),
        }
        .unwrap();
        let message = json!({"type": name, "note": note, "cbor": hex::encode(bytes), "json": read});
        lines.push(format!("    {}", serde_json::to_string(&message).unwrap()));
    }
    let text = format!(
        "{{\n  \"name\": \"messages in a Workflow SDK World's shapes\",\n  \"source\": \"crates/core/tests/wire_vectors.rs\",\n  \"kind\": \"wire-read\",\n  \"messages\": [\n{}\n  ]\n}}\n",
        lines.join(",\n")
    );
    let path = format!("{VECTORS}/wire-read/sdk-shapes.json");
    if std::env::var_os("UPDATE_VECTORS").is_some() {
        fs::create_dir_all(format!("{VECTORS}/wire-read")).unwrap();
        fs::write(&path, &text).unwrap();
    }
    assert!(
        fs::read_to_string(&path).unwrap_or_default() == text,
        "{path} is stale: run UPDATE_VECTORS=1 cargo test -p workflow-sdk-rs-core --test wire_vectors"
    );
}
