//! The pure vectors in `spec/vectors/pure`: each call's reply is the one
//! every host's core gives. A wrapped payload's compressed bytes are its
//! codec's implementation's, so a payload is compared by its format and the
//! value it opens to.

use std::fs;

use serde::Deserialize;
use workflow_sdk_rs_core::envelope;
use workflow_sdk_rs_core::protocol::pure::{PureCall, PureReply};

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
        let wrap = matches!(vector.call, PureCall::Wrap { .. });
        let reply = workflow_sdk_rs_core::pure::call(vector.call)
            .unwrap_or_else(|error| panic!("{}: {error}", vector.name));
        match (&reply, &vector.reply) {
            (PureReply::Bytes { bytes: got }, PureReply::Bytes { bytes: want }) if wrap => {
                let (got, want) = (got.as_bytes(), want.as_bytes());
                assert_eq!(got.get(..4), want.get(..4), "{}: format", vector.name);
                assert_eq!(
                    envelope::open_value(got, None).unwrap(),
                    envelope::open_value(want, None).unwrap(),
                    "{}: value",
                    vector.name
                );
            }
            _ => assert_eq!(reply, vector.reply, "{}", vector.name),
        }
        count += 1;
    }
    assert!(count > 0, "no pure vectors in {dir}");
}
