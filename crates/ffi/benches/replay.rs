//! Measures an orchestrator delivery that replays a long log, over bytes as a
//! host drives it: `spec/vectors/bench/orchestrator-replay.json`, 1,001 events.
//!
//! For CBOR and JSON it reports the whole delivery, the decoding of the
//! log's page alone, and the cost per event. Run it with
//! `cargo bench -p workflow-sdk-rs-ffi`.

use std::fs;
use std::hint::black_box;
use std::time::{Duration, Instant};

use serde::Deserialize;
use workflow_sdk_rs_ffi::session::{Format, Host, Session, Status};
use workflow_sdk_rs_protocol::cbor;
use workflow_sdk_rs_protocol::worker::{self, Command, DeliveryStart, Feed};

const BUDGET: Duration = Duration::from_secs(2);

fn main() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/bench/orchestrator-replay.json"
    );
    let vector: Vector = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    let events = vector.events();
    println!("{} ({events} events)", vector.name);
    for (label, format) in [("CBOR", Format::Cbor), ("JSON", Format::Json)] {
        let script = Script::encode(&vector, format);
        let page = script.page();
        let delivery = per_round(|| script.play());
        let decode = per_round(|| decode(format, page));
        println!(
            "{label}: delivery {:.0} µs, page ({} bytes) decoded in {:.0} µs, {:.0} ns per event",
            delivery.as_secs_f64() * 1e6,
            page.len(),
            decode.as_secs_f64() * 1e6,
            decode.as_secs_f64() * 1e9 / events as f64,
        );
    }
}

/// A delivery's messages, encoded as the host sends them.
struct Script {
    format: Format,
    host: Host,
    start: Vec<u8>,
    calls: Vec<Call>,
}

enum Call {
    Feed(Vec<u8>),
    Command(Vec<u8>),
}

impl Script {
    fn encode(vector: &Vector, format: Format) -> Self {
        let calls = vector
            .script
            .iter()
            .filter_map(|step| match step {
                Step::Feed { feed } => Some(Call::Feed(encode(format, feed))),
                Step::Command { command } => Some(Call::Command(encode(format, command))),
                Step::Turn {} => None,
            })
            .collect();
        let mut host = Host::new(format);
        assert_eq!(host.describe(&encode(format, &vector.host)), Status::Ok);
        Script {
            format,
            host,
            start: encode(format, &vector.start),
            calls,
        }
    }

    /// The largest message: the page that holds the log.
    fn page(&self) -> &[u8] {
        self.calls
            .iter()
            .filter_map(|call| match call {
                Call::Feed(bytes) => Some(bytes.as_slice()),
                Call::Command(_) => None,
            })
            .max_by_key(|bytes| bytes.len())
            .unwrap()
    }

    fn play(&self) {
        let mut session = Session::new(self.format);
        assert_eq!(session.start(&self.host, &self.start), Status::Ok);
        for call in &self.calls {
            let status = match call {
                Call::Feed(bytes) => session.feed(bytes),
                Call::Command(bytes) => session.command(bytes),
            };
            assert_eq!(
                status,
                Status::Ok,
                "{}",
                String::from_utf8_lossy(session.reply())
            );
        }
        black_box(session.reply());
    }
}

#[derive(Deserialize)]
struct Vector {
    name: String,
    host: worker::Host,
    start: DeliveryStart,
    script: Vec<Step>,
}

impl Vector {
    fn events(&self) -> usize {
        let page = self.script.iter().find_map(|step| match step {
            Step::Feed { feed } => serde_json::to_value(feed)
                .ok()?
                .pointer("/answers/0/result/ok/events/data")?
                .as_array()
                .map(Vec::len),
            _ => None,
        });
        page.unwrap()
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Step {
    Feed { feed: Feed },
    Command { command: Command },
    Turn {},
}

fn encode<T: serde::Serialize>(format: Format, value: &T) -> Vec<u8> {
    match format {
        Format::Cbor => {
            let mut bytes = Vec::new();
            ciborium::into_writer(value, &mut bytes).unwrap();
            bytes
        }
        Format::Json => serde_json::to_vec(value).unwrap(),
    }
}

fn decode(format: Format, bytes: &[u8]) {
    let message: Feed = match format {
        Format::Cbor => cbor::from_slice(bytes).unwrap(),
        Format::Json => serde_json::from_slice(bytes).unwrap(),
    };
    black_box(message);
}

/// Runs `round` repeatedly for about `BUDGET` and returns its mean time.
fn per_round(mut round: impl FnMut()) -> Duration {
    round();
    let started = Instant::now();
    let mut rounds = 0u32;
    while started.elapsed() < BUDGET {
        round();
        rounds += 1;
    }
    started.elapsed() / rounds
}
