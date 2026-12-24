//! The wire vectors in `spec/vectors/wire`: messages of each worker
//! protocol and World rules type in JSON and in the CBOR the core writes,
//! which every binding decodes and encodes back byte for byte. They are
//! drawn from the delivery and World vectors, and from the World rules
//! deciding the World vectors' writes, keeping one message of each shape.
//!
//! Run with `UPDATE_VECTORS=1` to rewrite them after changing a wire type.

mod rules_store;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use workflow_native_core::protocol::client::{ClientCall, ClientResult};
use workflow_native_core::protocol::rules::{RulesAnswer, RulesCall, RulesNext, RulesStart};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::worker::{
    Command, CommandReply, DeliveryStart, HostMessage, Next, StepCommand,
};
use workflow_native_core::protocol::world::{WorldCall, WorldError, WorldResult};
use workflow_native_core::rules::Rules;

use rules_store::Store;

/// How deep a message's keys tell its shape.
const SHAPE_DEPTH: usize = 4;

const VECTORS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors");

#[test]
fn wire_vectors_are_current() {
    let mut wire = Wire::default();
    for path in vector_files("delivery") {
        let vector = read(&path);
        wire.add::<DeliveryStart>(&vector["start"]);
        for entry in vector["script"].as_array().unwrap() {
            if let Some(expect) = entry.get("expect") {
                wire.add::<Next>(expect);
            }
            if let Some(send) = entry.get("send") {
                wire.add::<HostMessage>(send);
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
            let mut store = Store::default();
            for entry in vector["script"].as_array().unwrap() {
                let client = entry.get("client").is_some();
                if let Some(call) = entry.get("client") {
                    wire.add::<ClientCall>(call);
                }
                if let Some(call) = entry.get("call") {
                    wire.add::<WorldCall>(call);
                    let now: Timestamp = serde_json::from_value(entry["now"].clone()).unwrap();
                    let call: WorldCall = serde_json::from_value(call.clone()).unwrap();
                    wire.decide(&store, now, &call);
                    let _ = store.call(now, call);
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
            "{path} is stale: run UPDATE_VECTORS=1 cargo test -p workflow-native-core --test wire_vectors"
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
        cbor4ii::serde::to_writer(&mut cbor, value).unwrap();
        self.messages
            .entry(name)
            .or_default()
            .push(json!({"json": canonical, "cbor": hex::encode(cbor)}));
    }

    /// Plays a call the World rules decide, keeping the machine's messages.
    fn decide(&mut self, store: &Store, now: Timestamp, call: &WorldCall) {
        let call = match call {
            WorldCall::EventsCreate(input) => RulesCall::EventsCreate(input.clone()),
            WorldCall::EventsCreateBatch(input) => RulesCall::EventsCreateBatch(input.clone()),
            _ => return,
        };
        let start = RulesStart {
            call,
            now,
            limits: store.limits.clone(),
            tag: None,
        };
        self.keep(&start);
        let mut machine = Rules::start(start);
        loop {
            self.keep(machine.next());
            match machine.next() {
                RulesNext::Read { reads } => {
                    let answer = RulesAnswer {
                        answers: reads.iter().map(|read| store.read(read)).collect(),
                    };
                    self.keep(&answer);
                    machine.send(answer).unwrap();
                }
                RulesNext::Done { .. } => return,
            }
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
