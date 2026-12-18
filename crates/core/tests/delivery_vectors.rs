//! The delivery vectors in `spec/vectors/delivery`, and the benchmarks'
//! deliveries in `spec/vectors/bench`: scripted deliveries played against
//! the machine.

use std::fs;

use serde::Deserialize;
use workflow_native_core::delivery::Delivery;
use workflow_native_core::protocol::worker::{
    Command, CommandReply, DeliveryStart, HostMessage, Next,
};

#[derive(Deserialize)]
struct Vector {
    name: String,
    start: DeliveryStart,
    script: Vec<Step>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Step {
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
            Step::Expect { expect } => {
                assert_eq!(&delivery.next(), expect, "{name}: step {index}")
            }
            Step::Send { send } => delivery
                .send(send.clone())
                .unwrap_or_else(|error| panic!("{name}: step {index}: {error}")),
            Step::Command { command, reply } => {
                let got = delivery
                    .command(command.clone())
                    .unwrap_or_else(|error| panic!("{name}: step {index}: {error}"));
                assert_eq!(&got, reply, "{name}: step {index}");
            }
        }
    }
    assert!(
        matches!(
            vector.script.last(),
            Some(Step::Expect {
                expect: Next::Done { .. }
            })
        ),
        "{name}: a script ends with the delivery's outcome"
    );
}
