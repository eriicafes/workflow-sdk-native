//! The delivery vectors in `spec/vectors/delivery`: scripted deliveries
//! played against the machine.

use std::fs;

use serde::Deserialize;
use workflow_native_core::delivery::Delivery;
use workflow_native_core::protocol::worker::{DeliveryStart, HostMessage, Next};

#[derive(Deserialize)]
struct Vector {
    name: String,
    start: DeliveryStart,
    script: Vec<Step>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Step {
    Expect(Next),
    Send(HostMessage),
}

#[test]
fn delivery_vectors() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/delivery");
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
            Step::Expect(want) => assert_eq!(&delivery.next(), want, "{name}: step {index}"),
            Step::Send(message) => delivery
                .send(message.clone())
                .unwrap_or_else(|error| panic!("{name}: step {index}: {error}")),
        }
    }
    assert!(
        matches!(vector.script.last(), Some(Step::Expect(Next::Done { .. }))),
        "{name}: a script ends with the delivery's outcome"
    );
}
