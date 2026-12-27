//! The delivery vectors in `spec/vectors/delivery`, and the benchmarks'
//! deliveries in `spec/vectors/bench`: scripted deliveries played against
//! a session. A script starts with the turn the session starts with, then
//! holds each feed and the turn it returns, and the commands workflow and
//! step code send between them.
//!
//! Compressed bytes differ between encoders, so a compressed payload is
//! compared by its codec and what it opens to.

use std::fs;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use workflow_sdk_rs_core::envelope;
use workflow_sdk_rs_core::protocol::worker::{
    Action, Command, CommandReply, DeliveryStart, Feed, Host, StepCommand, Turn,
};
use workflow_sdk_rs_core::session::Session;

#[derive(Deserialize)]
struct Vector {
    name: String,
    host: Host,
    start: DeliveryStart,
    script: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Entry {
    Feed {
        feed: Feed,
        turn: Turn,
    },
    Turn {
        turn: Turn,
    },
    Command {
        command: Command,
        reply: CommandReply,
    },
    StepCommand {
        #[serde(rename = "stepCommand")]
        step_command: StepCommand,
        reply: CommandReply,
    },
}

#[test]
fn delivery_vectors() {
    play_dir(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/delivery"
    ));
}

/// The benchmarks' deliveries play as the vectors do.
#[test]
fn bench_vectors() {
    play_dir(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/bench"
    ));
}

/// A resilient start whose `run_started` is answered without the run reads
/// the run before its log.
#[test]
fn resilient_start_answered_without_the_run() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/delivery/orchestrator-resilient-start.json"
    );
    let mut vector: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    let start: DeliveryStart = serde_json::from_value(vector["start"].take()).unwrap();
    let host: Host = serde_json::from_value(vector["host"].take()).unwrap();
    let script = vector["script"].as_array_mut().unwrap();
    let (mut session, _) = Session::start(Arc::new(host), start);
    // runs.get and events.list, refused; then run_started, answered without the
    // run.
    let mut turn = None;
    for entry in &mut script[1..4] {
        let feed = entry.get_mut("feed").unwrap();
        if let Some(answer) = feed.pointer_mut("/answers/0/result/ok/event") {
            answer.as_object_mut().unwrap().remove("run");
        }
        let feed: Feed = serde_json::from_value(feed.take()).unwrap();
        turn = Some(session.feed(feed).unwrap());
    }
    let turn = serde_json::to_value(turn.unwrap()).unwrap();
    assert_eq!(
        turn.pointer("/actions/0/call/method"),
        Some(&serde_json::Value::from("runs.get")),
        "{turn}"
    );
}

fn play_dir(dir: &str) {
    let mut count = 0;
    let mut failed = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_slice(&fs::read(&path).unwrap())
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        if std::panic::catch_unwind(|| play(&vector)).is_err() {
            failed.push(path.file_name().unwrap().to_owned());
        }
        count += 1;
    }
    assert!(count > 0);
    assert!(failed.is_empty(), "failed vectors: {failed:?}");
}

fn play(vector: &Vector) {
    let name = &vector.name;
    let (mut session, first) = Session::start(Arc::new(vector.host.clone()), vector.start.clone());
    let mut first = Some(first);
    for (index, step) in vector.script.iter().enumerate() {
        match step {
            Entry::Turn { turn } => {
                let got = first.take().unwrap_or_else(|| {
                    panic!("{name}: step {index}: only the start's turn stands alone")
                });
                assert_eq!(opened(&got), opened(turn), "{name}: step {index}");
            }
            Entry::Feed { feed, turn } => {
                let got = session
                    .feed(feed.clone())
                    .unwrap_or_else(|error| panic!("{name}: step {index}: {error}"));
                assert_eq!(opened(&got), opened(turn), "{name}: step {index}");
            }
            Entry::Command { command, reply } => {
                let got = session
                    .command(command.clone())
                    .unwrap_or_else(|error| panic!("{name}: step {index}: {error}"));
                assert_eq!(opened(&got), opened(reply), "{name}: step {index}");
            }
            Entry::StepCommand {
                step_command,
                reply,
            } => {
                let got = session
                    .step_command(step_command.clone())
                    .unwrap_or_else(|error| panic!("{name}: step {index}: {error}"));
                assert_eq!(opened(&got), opened(reply), "{name}: step {index}");
            }
        }
    }
    let ended = match vector.script.last() {
        Some(Entry::Feed { turn, .. } | Entry::Turn { turn }) => turn
            .actions
            .iter()
            .any(|action| matches!(action, Action::Done { .. })),
        _ => false,
    };
    assert!(ended, "{name}: a script ends with the delivery's outcome");
}

/// Returns a message as JSON with each compressed payload replaced by its
/// codec and the text it opens to.
fn opened(message: &impl Serialize) -> serde_json::Value {
    let mut value = serde_json::to_value(message).unwrap();
    open_payloads(&mut value);
    value
}

fn open_payloads(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(text) => {
            let Ok(bytes) = STANDARD.decode(text.as_bytes()) else {
                return;
            };
            let Some(prefix @ (b"zstd" | b"gzip")) = envelope::outer_prefix(&bytes) else {
                return;
            };
            let prefix = String::from_utf8_lossy(prefix).into_owned();
            let opened_text = envelope::open(&bytes, None).expect("a compressed payload opens");
            *text = format!("{prefix} {}", String::from_utf8_lossy(&opened_text));
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(open_payloads),
        serde_json::Value::Object(entries) => entries.values_mut().for_each(open_payloads),
        _ => {}
    }
}
