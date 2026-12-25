//! The delivery vectors in `spec/vectors/delivery`, and the benchmarks'
//! deliveries in `spec/vectors/bench`: scripted deliveries played against
//! the machine.
//!
//! Compressed bytes differ between encoders, so a compressed payload is
//! compared by its codec and what it opens to.

use std::fs;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use workflow_native_core::delivery::Delivery;
use workflow_native_core::envelope;
use workflow_native_core::protocol::worker::{
    Command, CommandReply, DeliveryStart, HostMessage, Next, StepCommand,
};

#[derive(Deserialize)]
struct Vector {
    name: String,
    start: DeliveryStart,
    script: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Entry {
    Expect {
        expect: Next,
    },
    Send {
        send: HostMessage,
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
    let script = vector["script"].as_array_mut().unwrap();
    let mut delivery = Delivery::start(start);
    // runs.get, refused; then run_started, answered without the run.
    for entry in &mut script[..4] {
        if let Some(send) = entry.get_mut("send") {
            if let Some(answer) = send.pointer_mut("/input/completed/0/result/ok/event") {
                answer.as_object_mut().unwrap().remove("run");
            }
            let send: HostMessage = serde_json::from_value(send.take()).unwrap();
            delivery.send(send).unwrap();
        }
    }
    let next = serde_json::to_value(delivery.next()).unwrap();
    assert_eq!(
        next.pointer("/effects/0/call/method"),
        Some(&serde_json::Value::from("runs.get")),
        "{next}"
    );
}

fn play_dir(dir: &str) {
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_slice(&fs::read(&path).unwrap())
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        play(&vector);
        count += 1;
    }
    assert!(count > 0);
}

fn play(vector: &Vector) {
    let name = &vector.name;
    let mut delivery = Delivery::start(vector.start.clone());
    for (index, step) in vector.script.iter().enumerate() {
        match step {
            Entry::Expect { expect } => {
                assert_eq!(
                    opened(&delivery.next()),
                    opened(expect),
                    "{name}: step {index}"
                )
            }
            Entry::Send { send } => delivery
                .send(send.clone())
                .unwrap_or_else(|error| panic!("{name}: step {index}: {error}")),
            Entry::Command { command, reply } => {
                let got = delivery
                    .command(command.clone())
                    .unwrap_or_else(|error| panic!("{name}: step {index}: {error}"));
                assert_eq!(opened(&got), opened(reply), "{name}: step {index}");
            }
            Entry::StepCommand {
                step_command,
                reply,
            } => {
                let got = delivery
                    .step_command(step_command.clone())
                    .unwrap_or_else(|error| panic!("{name}: step {index}: {error}"));
                assert_eq!(opened(&got), opened(reply), "{name}: step {index}");
            }
        }
    }
    assert!(
        matches!(
            vector.script.last(),
            Some(Entry::Expect {
                expect: Next::Done { .. }
            })
        ),
        "{name}: a script ends with the delivery's outcome"
    );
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
