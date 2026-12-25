//! The pure vectors in `spec/vectors/pure`: each call's reply is the one
//! every host's core gives.

use std::fs;

use serde::Deserialize;
use workflow_native_core::protocol::pure::{PureCall, PureReply};

#[derive(Deserialize)]
struct Vector {
    name: String,
    call: PureCall,
    reply: PureReply,
}

#[test]
fn pure_vectors() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/pure");
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let reply = workflow_native_core::pure::call(vector.call)
            .unwrap_or_else(|error| panic!("{}: {error}", vector.name));
        assert_eq!(reply, vector.reply, "{}", vector.name);
        count += 1;
    }
    assert!(count > 0, "no pure vectors in {dir}");
}
