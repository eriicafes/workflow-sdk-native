//! The C ABI: the delivery vectors played over bytes, in CBOR and JSON, and
//! the errors a session reports. A compressed payload is compared by its
//! codec and what it opens to, since compressed bytes differ between
//! encoders.

use std::fs;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use workflow_native_core::envelope;
use workflow_native_ffi::session::{Format, Session, Status};
use workflow_native_ffi::{
    wfn_delivery_command, wfn_delivery_free, wfn_delivery_new, wfn_delivery_next,
    wfn_delivery_output, wfn_delivery_output_len, wfn_delivery_send, wfn_delivery_start,
    wfn_delivery_step_command,
};
use workflow_native_protocol::worker::{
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
fn vectors_over_each_format() {
    let vectors = vectors();
    assert!(!vectors.is_empty());
    for vector in &vectors {
        play(vector, Format::Cbor);
        #[cfg(feature = "json")]
        play(vector, Format::Json);
    }
}

#[test]
fn vectors_over_the_c_abi() {
    for vector in vectors() {
        let name = &vector.name;
        let session = wfn_delivery_new(0);
        assert!(!session.is_null());
        let start = cbor(&vector.start);
        // SAFETY: the session is live and the buffers are the test's.
        unsafe {
            assert_eq!(wfn_delivery_start(session, start.as_ptr(), start.len()), 0);
            for (index, step) in vector.script.iter().enumerate() {
                match step {
                    Entry::Expect { expect } => {
                        let output = std::slice::from_raw_parts(
                            wfn_delivery_output(session),
                            wfn_delivery_output_len(session),
                        );
                        let next: Next = ciborium::from_reader(output).unwrap();
                        assert_eq!(opened(&next), opened(expect), "{name}: step {index}");
                    }
                    Entry::Send { send } => {
                        let input = cbor(send);
                        let status = wfn_delivery_send(session, input.as_ptr(), input.len());
                        assert_eq!(status, 0, "{name}: step {index}");
                    }
                    Entry::Command { command, reply } => {
                        let input = cbor(command);
                        let status = wfn_delivery_command(session, input.as_ptr(), input.len());
                        assert_eq!(status, 0, "{name}: step {index}");
                        let output = std::slice::from_raw_parts(
                            wfn_delivery_output(session),
                            wfn_delivery_output_len(session),
                        );
                        let got: CommandReply = ciborium::from_reader(output).unwrap();
                        assert_eq!(opened(&got), opened(reply), "{name}: step {index}");
                    }
                    Entry::StepCommand {
                        step_command,
                        reply,
                    } => {
                        let input = cbor(step_command);
                        let status =
                            wfn_delivery_step_command(session, input.as_ptr(), input.len());
                        assert_eq!(status, 0, "{name}: step {index}");
                        let output = std::slice::from_raw_parts(
                            wfn_delivery_output(session),
                            wfn_delivery_output_len(session),
                        );
                        let got: CommandReply = ciborium::from_reader(output).unwrap();
                        assert_eq!(opened(&got), opened(reply), "{name}: step {index}");
                    }
                }
            }
            wfn_delivery_free(session);
        }
    }
}

#[cfg(feature = "json")]
#[test]
fn errors_leave_their_message_in_the_output() {
    let vector = &vectors()[0];
    let mut session = Session::new(Format::Json);

    assert_eq!(session.current(), Status::Misuse);
    assert_eq!(text(&session), "the delivery has not started");
    assert_eq!(session.send(b"{}"), Status::Decode);

    assert_eq!(session.start(b"not json"), Status::Decode);
    let start = serde_json::to_vec(&vector.start).unwrap();
    assert_eq!(session.start(&start), Status::Ok);
    assert_eq!(session.start(&start), Status::Misuse);
    assert_eq!(text(&session), "the delivery has already started");

    // The machine asks for the run first; a step result is out of order.
    let step_result = br#"{"now":0,"input":{"type":"stepsCompleted","completed":[{"stepId":"step_1","outcome":{"type":"completed","output":""}}]}}"#;
    assert_eq!(session.send(step_result), Status::Protocol);
    assert!(text(&session).starts_with("worker protocol:"));

    // The session still answers after an error.
    assert_eq!(session.current(), Status::Ok);
    let next: Next = serde_json::from_slice(session.output()).unwrap();
    assert!(matches!(next, Next::Effects { .. }));
}

#[test]
fn invalid_arguments_are_refused() {
    assert!(wfn_delivery_new(7).is_null());
    #[cfg(not(feature = "json"))]
    assert!(wfn_delivery_new(1).is_null());
    // SAFETY: null sessions are allowed and nothing is read.
    unsafe {
        assert_eq!(wfn_delivery_next(std::ptr::null_mut()), 3);
        assert_eq!(
            wfn_delivery_send(std::ptr::null_mut(), std::ptr::null(), 0),
            3
        );
        assert_eq!(wfn_delivery_output_len(std::ptr::null()), 0);
        wfn_delivery_free(std::ptr::null_mut());

        let session = wfn_delivery_new(0);
        assert_eq!(wfn_delivery_start(session, std::ptr::null(), 4), 3);
        wfn_delivery_free(session);
    }
}

#[test]
fn times_written_as_floats_are_read() {
    // cbor-x writes integers past 32 bits as floats.
    let vector = &vectors()[0];
    let mut start = ciborium::Value::serialized(&vector.start).unwrap();
    let ciborium::Value::Map(fields) = &mut start else {
        panic!("a start is a map")
    };
    let now = fields
        .iter_mut()
        .find(|(key, _)| key.as_text() == Some("now"))
        .unwrap();
    now.1 = ciborium::Value::Float(vector.start.now.0 as f64);
    let mut session = Session::new(Format::Cbor);
    assert_eq!(
        session.start(&cbor(&start)),
        Status::Ok,
        "{}",
        text(&session)
    );
}

fn play(vector: &Vector, format: Format) {
    let name = &vector.name;
    let mut session = Session::new(format);
    assert_eq!(
        session.start(&encode(format, &vector.start)),
        Status::Ok,
        "{name}: {}",
        text(&session)
    );
    for (index, step) in vector.script.iter().enumerate() {
        match step {
            Entry::Expect { expect } => {
                let next: Next = decode(format, session.output());
                assert_eq!(
                    opened(&next),
                    opened(expect),
                    "{name} ({format:?}): step {index}"
                );
            }
            Entry::StepCommand {
                step_command,
                reply,
            } => {
                let status = session.step_command(&encode(format, step_command));
                assert_eq!(
                    status,
                    Status::Ok,
                    "{name}: step {index}: {}",
                    text(&session)
                );
                let got: CommandReply = decode(format, session.output());
                assert_eq!(
                    opened(&got),
                    opened(reply),
                    "{name} ({format:?}): step {index}"
                );
            }
            Entry::Command { command, reply } => {
                let status = session.command(&encode(format, command));
                assert_eq!(
                    status,
                    Status::Ok,
                    "{name}: step {index}: {}",
                    text(&session)
                );
                let got: CommandReply = decode(format, session.output());
                assert_eq!(
                    opened(&got),
                    opened(reply),
                    "{name} ({format:?}): step {index}"
                );
            }
            Entry::Send { send } => {
                let status = session.send(&encode(format, send));
                assert_eq!(
                    status,
                    Status::Ok,
                    "{name}: step {index}: {}",
                    text(&session)
                );
            }
        }
    }
}

fn vectors() -> Vec<Vector> {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/delivery");
    let mut paths: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    paths.sort();
    paths
        .iter()
        .map(|path| serde_json::from_slice(&fs::read(path).unwrap()).unwrap())
        .collect()
}

fn encode<T: serde::Serialize>(format: Format, value: &T) -> Vec<u8> {
    match format {
        Format::Cbor => cbor(value),
        #[cfg(feature = "json")]
        Format::Json => serde_json::to_vec(value).unwrap(),
    }
}

fn decode<T: serde::de::DeserializeOwned>(format: Format, bytes: &[u8]) -> T {
    match format {
        Format::Cbor => ciborium::from_reader(bytes).unwrap(),
        #[cfg(feature = "json")]
        Format::Json => serde_json::from_slice(bytes).unwrap(),
    }
}

fn cbor<T: serde::Serialize>(value: &T) -> Vec<u8> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).unwrap();
    bytes
}

fn text(session: &Session) -> &str {
    std::str::from_utf8(session.output()).unwrap()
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
            let opened = envelope::open(&bytes, None).expect("a compressed payload opens");
            *text = format!("{prefix} {}", String::from_utf8_lossy(&opened));
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(open_payloads),
        serde_json::Value::Object(entries) => entries.values_mut().for_each(open_payloads),
        _ => {}
    }
}
