//! Converts between the protocol's JSON and what a Workflow SDK World sees,
//! one JSON line in and one out:
//!
//! - `{"world": result}` or `{"client": result}`, an answer to a World or
//!   client call in a Workflow SDK World's shapes (`result` is `{"ok": ...}`
//!   or `{"err": ...}`), is written in the protocol's form, as the core
//!   reads it.
//! - `{"call": call}`, a World call in the protocol's JSON, is written as
//!   `{"cbor": hex}`, the CBOR the core sends it in, whose times a host's
//!   CBOR decoder reads as its own times (JavaScript `Date`s).
//!
//! The vector generators use it to play the World vectors' calls and write
//! their answers:
//!
//! ```sh
//! cargo run -q -p workflow-native-protocol --example protocol_form
//! ```

use std::io::{self, BufRead, Write};

use serde::{Deserialize, Serialize};
use workflow_native_protocol::client::ClientResult;
use workflow_native_protocol::world::{WorldCall, WorldError, WorldResult};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Line {
    World(Outcome<WorldResult>),
    Client(Outcome<ClientResult>),
    Call(WorldCall),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Outcome<T> {
    Ok(T),
    Err(Box<WorldError>),
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut out = io::stdout().lock();
    for (index, line) in io::stdin().lock().lines().enumerate() {
        let line = line?;
        let read: Line = serde_json::from_str(&line)
            .map_err(|error| format!("line {index}: {error}: {line}"))?;
        let written = match read {
            Line::World(outcome) => serde_json::to_string(&outcome)?,
            Line::Client(outcome) => serde_json::to_string(&outcome)?,
            Line::Call(call) => {
                let mut cbor = Vec::new();
                workflow_native_protocol::cbor::to_writer(&mut cbor, &call)?;
                serde_json::json!({ "cbor": hex(&cbor) }).to_string()
            }
        };
        writeln!(out, "{written}")?;
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
