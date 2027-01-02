//! The C ABI: the delivery vectors played over bytes, in CBOR and JSON, and
//! the errors a session reports. A compressed payload is compared by its
//! codec and what it opens to, since compressed bytes differ between
//! encoders.

use std::fs;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use workflow_sdk_rs_core::envelope;
use workflow_sdk_rs_ffi::session::{Format, Host, Session, Status};
use workflow_sdk_rs_ffi::{
    WfnOutput, wdk_call_free, wdk_call_new, wdk_call_send, wdk_call_start, wdk_delivery_command,
    wdk_delivery_feed, wdk_delivery_free, wdk_delivery_new, wdk_delivery_start,
    wdk_delivery_step_command, wdk_host_describe, wdk_host_free, wdk_host_new,
};
use workflow_sdk_rs_protocol::worker::{
    self, Command, CommandReply, DeliveryStart, Feed, StepCommand, Turn,
};

#[derive(Deserialize)]
struct Vector {
    name: String,
    host: worker::Host,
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
        let session = wdk_delivery_new(0);
        assert!(!session.is_null());
        let description = cbor(&vector.host);
        let start = cbor(&vector.start);
        // SAFETY: the session is live and the buffers are the test's.
        unsafe {
            let host = wdk_host_new(0);
            let output = wdk_host_describe(host, description.as_ptr(), description.len());
            assert_eq!(status(output), 0, "{name}: {}", message(output));
            let mut output = wdk_delivery_start(session, host, start.as_ptr(), start.len());
            // The delivery goes on without its host.
            wdk_host_free(host);
            assert_eq!(status(output), 0, "{name}: {}", message(output));
            for (index, step) in vector.script.iter().enumerate() {
                match step {
                    Entry::Turn { turn: want } => {
                        let turn: Turn = reply(output);
                        assert_eq!(opened(&turn), opened(want), "{name}: step {index}");
                    }
                    Entry::Feed { feed, turn: want } => {
                        let input = cbor(feed);
                        output = wdk_delivery_feed(session, input.as_ptr(), input.len());
                        assert_eq!(status(output), 0, "{name}: step {index}");
                        let turn: Turn = reply(output);
                        assert_eq!(opened(&turn), opened(want), "{name}: step {index}");
                    }
                    Entry::Command {
                        command,
                        reply: want,
                    } => {
                        let input = cbor(command);
                        let got = wdk_delivery_command(session, input.as_ptr(), input.len());
                        assert_eq!(status(got), 0, "{name}: step {index}");
                        let got: CommandReply = reply(got);
                        assert_eq!(opened(&got), opened(want), "{name}: step {index}");
                    }
                    Entry::StepCommand {
                        step_command,
                        reply: want,
                    } => {
                        let input = cbor(step_command);
                        let got = wdk_delivery_step_command(session, input.as_ptr(), input.len());
                        assert_eq!(status(got), 0, "{name}: step {index}");
                        let got: CommandReply = reply(got);
                        assert_eq!(opened(&got), opened(want), "{name}: step {index}");
                    }
                }
            }
            wdk_delivery_free(session);
        }
    }
}

/// A run_created decided over the C ABI: the session reads the run, finds
/// none, commits the run's record and its first event, and answers with
/// the event.
#[test]
fn a_call_over_the_c_abi() {
    use workflow_sdk_rs_protocol::rules::{Match, Write};
    use workflow_sdk_rs_protocol::transactions::{CallNext, CallStart, TransactionAnswer};
    use workflow_sdk_rs_protocol::world::WorldResult;

    let run_id = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
    let start: CallStart = serde_json::from_value(serde_json::json!({
        "protocolVersion": workflow_sdk_rs_protocol::PROTOCOL_VERSION,
        "call": {"method": "events.create", "input": {"runId": run_id, "event": {
            "eventType": "run_created", "specVersion": 9,
            "data": {"deploymentId": "dpl_1", "workflowName": "order", "input": "ZGV2bFsxXQ=="}
        }}},
        "now": 1_742_984_105_076_i64,
        "transactions": {"limits": {"maxEvents": 25_000, "hookRetentionDays": 30.0}}
    }))
    .unwrap();
    // As the core's own encoder writes it: whole floats stay floats.
    let mut encoded = Vec::new();
    workflow_sdk_rs_protocol::cbor::write(&mut encoded, &start).unwrap();
    let session = wdk_call_new(0);
    assert!(!session.is_null());
    let mut committed = None;
    // SAFETY: the session is live and the buffers are the test's.
    unsafe {
        let mut output = wdk_call_start(session, encoded.as_ptr(), encoded.len());
        assert_eq!(status(output), 0, "{}", message(output));
        let result = loop {
            let answer = match reply(output) {
                CallNext::Read { lookups } => TransactionAnswer::Matches {
                    matches: lookups.iter().map(|_| Match::None).collect(),
                },
                CallNext::Commit { changes } => {
                    committed = Some(changes);
                    TransactionAnswer::Committed
                }
                CallNext::Done { result, .. } => break result,
            };
            let answer = cbor(&answer);
            output = wdk_call_send(session, answer.as_ptr(), answer.len());
            assert_eq!(status(output), 0, "{}", message(output));
        };
        wdk_call_free(session);
        let changes = committed.expect("a commit");
        assert_eq!(changes.events.len(), 1);
        assert_eq!(
            changes.events[0].event_id.to_string(),
            "evnt_00000000000000000000000001"
        );
        assert!(matches!(
            changes.writes.as_slice(),
            [Write::PutRun { record }] if record.event_count == 1 && record.seq_in_band == 1
        ));
        assert!(matches!(result, Ok(WorldResult::Event(result)) if result.event.is_some()));
    }
}

#[cfg(feature = "json")]
#[test]
fn errors_leave_their_message_in_the_output() {
    // An orchestrator's delivery, which reads its run first.
    let vector = &vector("orchestrator-abort-recorded");
    let host = described(Format::Json, &vector.host);
    let mut session = Session::new(Format::Json);

    assert_eq!(session.feed(b"{}"), Status::Decode);
    assert_eq!(session.command(br#"{"type":"noop"}"#), Status::Decode);

    assert_eq!(session.start(&host, b"not json"), Status::Decode);
    let start = serde_json::to_vec(&vector.start).unwrap();
    assert_eq!(session.start(&host, &start), Status::Ok);
    assert_eq!(session.start(&host, &start), Status::Misuse);
    assert_eq!(text(&session), "the delivery has already started");

    // The session asks for the run first; a step's end is out of order.
    let step_done = br#"{"now":0,"answers":[{"type":"stepDone","stepId":"step_1","outcome":{"type":"completed","output":""}}]}"#;
    assert_eq!(session.feed(step_done), Status::Protocol);
    assert!(text(&session).starts_with("worker protocol:"));

    // The session still answers after an error: a run that can't be read has
    // its log read before the delivery ends.
    for id in 1..=2 {
        let answer = format!(
            r#"{{"now":0,"answers":[{{"type":"worldResult","id":{id},"result":{{"err":{{"code":"internal","message":"down"}}}}}}]}}"#
        );
        let status = session.feed(answer.as_bytes());
        assert_eq!(status, Status::Ok, "{}", text(&session));
    }
    let turn: Turn = serde_json::from_slice(session.reply()).unwrap();
    assert!(matches!(
        turn.actions.as_slice(),
        [workflow_sdk_rs_protocol::worker::Action::Done { .. }]
    ));
}

#[test]
fn cbor_errors_are_described_in_words() {
    let host = described(Format::Cbor, &worker::Host::default());
    let mut session = Session::new(Format::Cbor);
    // A JSON object read as CBOR: a text string, not a map.
    assert_eq!(session.start(&host, br#"{"stepName":"x"}"#), Status::Decode);
    assert_eq!(
        text(&session),
        "not valid CBOR: unexpected initial byte 0x7b (reading map)"
    );
    // A map missing a field its type needs.
    assert_eq!(
        session.start(&host, &cbor(&serde_json::json!({}))),
        Status::Decode
    );
    assert!(
        text(&session).starts_with("missing field"),
        "{}",
        text(&session)
    );
}

#[test]
fn invalid_arguments_are_refused() {
    assert!(wdk_delivery_new(7).is_null());
    #[cfg(not(feature = "json"))]
    assert!(wdk_delivery_new(1).is_null());
    // SAFETY: null sessions are allowed and nothing is read.
    unsafe {
        let output = wdk_delivery_feed(std::ptr::null_mut(), std::ptr::null(), 0);
        assert_eq!(status(output), 3);
        assert_eq!(message(output), "the session is null");
        wdk_delivery_free(std::ptr::null_mut());

        let session = wdk_delivery_new(0);
        let output = wdk_delivery_start(session, std::ptr::null(), std::ptr::null(), 0);
        assert_eq!(status(output), 3);
        assert_eq!(message(output), "the host is null");
        let host = wdk_host_new(0);
        let output = wdk_delivery_start(session, host, std::ptr::null(), 0);
        assert_eq!(status(output), 3);
        assert_eq!(message(output), "the host has not been described");
        let output = wdk_host_describe(host, std::ptr::null(), 4);
        assert_eq!(status(output), 3);
        let output = wdk_delivery_start(session, host, std::ptr::null(), 4);
        assert_eq!(status(output), 3);
        assert_eq!(message(output), "the input is null");
        wdk_delivery_free(session);
        wdk_host_free(host);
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
    let host = described(Format::Cbor, &vector.host);
    let mut session = Session::new(Format::Cbor);
    assert_eq!(
        session.start(&host, &cbor(&start)),
        Status::Ok,
        "{}",
        text(&session)
    );
}

/// A host described as `description`.
fn described(format: Format, description: &worker::Host) -> Host {
    let mut host = Host::new(format);
    assert_eq!(host.describe(&encode(format, description)), Status::Ok);
    host
}

fn play(vector: &Vector, format: Format) {
    let name = &vector.name;
    let host = described(format, &vector.host);
    let mut session = Session::new(format);
    assert_eq!(
        session.start(&host, &encode(format, &vector.start)),
        Status::Ok,
        "{name}: {}",
        text(&session)
    );
    for (index, step) in vector.script.iter().enumerate() {
        match step {
            Entry::Turn { turn } => {
                let got: Turn = decode(format, session.reply());
                assert_eq!(
                    opened(&got),
                    opened(turn),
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
                let got: CommandReply = decode(format, session.reply());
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
                let got: CommandReply = decode(format, session.reply());
                assert_eq!(
                    opened(&got),
                    opened(reply),
                    "{name} ({format:?}): step {index}"
                );
            }
            Entry::Feed { feed, turn } => {
                let status = session.feed(&encode(format, feed));
                assert_eq!(
                    status,
                    Status::Ok,
                    "{name}: step {index}: {}",
                    text(&session)
                );
                let got: Turn = decode(format, session.reply());
                assert_eq!(
                    opened(&got),
                    opened(turn),
                    "{name} ({format:?}): step {index}"
                );
            }
        }
    }
}

#[cfg(feature = "json")]
fn vector(file: &str) -> Vector {
    let path = format!(
        "{}/../../spec/vectors/delivery/{file}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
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

fn decode<T: serde::de::DeserializeOwned + workflow_sdk_rs_protocol::cbor::Decode>(
    format: Format,
    bytes: &[u8],
) -> T {
    match format {
        Format::Cbor => workflow_sdk_rs_protocol::cbor::from_slice(bytes).unwrap(),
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
    std::str::from_utf8(session.reply()).unwrap()
}

/// The bytes of a call's output.
///
/// # Safety
///
/// The output is of a live session's last call.
unsafe fn output_bytes<'a>(output: WfnOutput) -> &'a [u8] {
    // SAFETY: the caller passes the output of a live session's last call.
    unsafe { std::slice::from_raw_parts(output.ptr, output.len) }
}

/// The status of a call's output.
unsafe fn status(output: WfnOutput) -> u8 {
    // SAFETY: as in `output_bytes`.
    unsafe { output_bytes(output)[0] }
}

/// The error of a call's output.
unsafe fn message(output: WfnOutput) -> String {
    // SAFETY: as in `output_bytes`.
    String::from_utf8_lossy(unsafe { &output_bytes(output)[1..] }).into_owned()
}

/// The reply of a call's output, decoded.
unsafe fn reply<T: serde::de::DeserializeOwned + workflow_sdk_rs_protocol::cbor::Decode>(
    output: WfnOutput,
) -> T {
    // SAFETY: as in `output_bytes`.
    workflow_sdk_rs_protocol::cbor::from_slice(unsafe { &output_bytes(output)[1..] }).unwrap()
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
