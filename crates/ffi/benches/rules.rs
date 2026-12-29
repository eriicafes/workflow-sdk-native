//! Measures the World rules deciding an inline step's writes, its first
//! `step_started` with its input and its `step_completed`, on a Store that
//! answers their reads from memory: over CBOR bytes through a call
//! session, as a host drives it, and on the rules machine alone. Each is
//! run with payloads of 100 bytes and of 100 KB. It also measures in-band
//! batches of `step_created` on the machine.
//!
//! Run it with `cargo bench -p workflow-sdk-rs-ffi --bench rules`, and
//! `-- <filter>` to run the measurements whose label holds the filter.

use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::{Duration, Instant};

use workflow_sdk_rs_core::rules::Rules;
use workflow_sdk_rs_ffi::session::{CallSession, Format, Status};
use workflow_sdk_rs_protocol::cbor;
use workflow_sdk_rs_protocol::entities::Step;
use workflow_sdk_rs_protocol::event::{
    CreateEventRequest, EventKind, RunCreatedData, StepCreatedData, StepResultData, StepStartedData,
};
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::payload::Payload;
use workflow_sdk_rs_protocol::rules::{
    RulesAnswer, RulesCall, RulesDecision, RulesLimits, RulesNext, RulesRead, RulesRecord,
    RulesStart, RulesWrite, RunRecord,
};
use workflow_sdk_rs_protocol::store::{CallNext, CallStart, StoreAnswer, StoreConfig};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{
    EventsCreateBatchInput, EventsCreateInput, EventsCreateOptions,
};

const BUDGET: Duration = Duration::from_secs(2);
const RUN: &str = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
const NOW: Timestamp = Timestamp(1_742_984_105_076);

fn main() {
    // `cargo bench --bench rules -- <filter>` runs the measurements whose
    // label holds the filter.
    let filter = std::env::args().skip(1).find(|arg| !arg.starts_with('-'));
    let runs = |label: &str| {
        filter
            .as_deref()
            .is_none_or(|filter| label.contains(filter))
    };
    let payloads = [
        ("100 B payload", Payload::from(vec![b'a'; 100])),
        ("100 KB payload", Payload::from(vec![b'a'; 100 << 10])),
    ];
    for (label, payload) in payloads {
        if !runs(label) {
            continue;
        }
        let session = per_step(&payload, Drive::Session);
        let machine = per_step(&payload, Drive::Machine);
        println!(
            "{label}: {:.1} µs a step over CBOR, {:.1} µs of it in the session; {:.1} µs on the machine alone",
            session.total.as_secs_f64() * 1e6,
            session.core.as_secs_f64() * 1e6,
            machine.total.as_secs_f64() * 1e6,
        );
    }
    for size in [1, 8, 64] {
        let label = format!("a batch of {size} step_created");
        if !runs(&label) {
            continue;
        }
        let batch = per_batch(size);
        println!(
            "{label}: {:.1} µs on the machine, {:.2} µs an event",
            batch.as_secs_f64() * 1e6,
            batch.as_secs_f64() * 1e6 / f64::from(size),
        );
    }
}

/// The time the machine takes to decide an in-band batch of `size`
/// step_created, averaged over the budget.
fn per_batch(size: u32) -> Duration {
    let mut world = World::default();
    world.create(run_created(), None, Drive::Machine);
    world.create(
        new_event(EventKind::RunStarted(None), ""),
        Some(1),
        Drive::Machine,
    );
    let input = Payload::from(vec![b'a'; 100]);
    let mut batches = 0u32;
    let started = Instant::now();
    while started.elapsed() < BUDGET {
        let events = (0..size)
            .map(|n| {
                let created = EventKind::StepCreated(StepCreatedData {
                    step_name: "add".into(),
                    input: input.clone(),
                    ..StepCreatedData::default()
                });
                new_event(created, &format!("step_{batches}_{n}"))
            })
            .collect();
        let start = world.start(RulesCall::EventsCreateBatch(EventsCreateBatchInput {
            run_id: RunId(RUN.into()),
            events,
            in_band: true,
            expected_seq_in_band: Some(world.runs[RUN].seq_in_band),
            event_count: Some(world.events),
        }));
        let decision = world.on_machine(start);
        world.commit(decision.events.len(), black_box(decision.writes));
        batches += 1;
    }
    started.elapsed() / batches
}

#[derive(Clone, Copy)]
enum Drive {
    Session,
    Machine,
}

/// The time a step's two writes take, and the part of it spent in the call
/// session's calls, averaged over the budget.
struct Timing {
    total: Duration,
    core: Duration,
}

fn per_step(payload: &Payload, drive: Drive) -> Timing {
    let mut world = World::default();
    world.create(run_created(), None, drive);
    world.create(new_event(EventKind::RunStarted(None), ""), Some(1), drive);
    world.core = Duration::ZERO;
    let mut steps = 0u32;
    let started = Instant::now();
    while started.elapsed() < BUDGET {
        world.step(&format!("step_{steps}"), payload, drive);
        steps += 1;
    }
    Timing {
        total: started.elapsed() / steps,
        core: world.core / steps,
    }
}

/// A World holding its records in memory. Its step records keep no
/// payloads, which stay in the events.
#[derive(Default)]
struct World {
    runs: BTreeMap<String, RunRecord>,
    steps: BTreeMap<String, Step>,
    events: u64,
    /// The time spent in the call session's calls.
    core: Duration,
}

impl World {
    fn step(&mut self, id: &str, payload: &Payload, drive: Drive) {
        let started = EventKind::StepStarted(StepStartedData {
            step_name: "add".into(),
            workflow_name: "order".into(),
            attempt: 1,
            input: Some(payload.clone()),
            inline: true,
        });
        let seq = self.runs[RUN].seq_in_band;
        self.create(new_event(started, id), Some(seq), drive);
        let completed = EventKind::StepCompleted(StepResultData {
            step_name: "add".into(),
            attempt: 1,
            result: Some(payload.clone()),
            ..StepResultData::default()
        });
        let seq = self.runs[RUN].seq_in_band;
        self.create(new_event(completed, id), Some(seq), drive);
    }

    fn create(&mut self, event: CreateEventRequest, expected: Option<u64>, drive: Drive) {
        let start = self.start(RulesCall::EventsCreate(Box::new(EventsCreateInput {
            run_id: RunId(RUN.into()),
            event,
            options: EventsCreateOptions {
                in_band: expected.is_some(),
                expected_seq_in_band: expected,
                event_count: Some(self.events),
                ..EventsCreateOptions::default()
            },
        })));
        match drive {
            Drive::Session => self.over_bytes(start),
            Drive::Machine => {
                let decision = self.on_machine(start);
                assert!(decision.error.is_none(), "{:?}", decision.error);
                self.commit(decision.events.len(), black_box(decision.writes));
            }
        }
    }

    fn start(&self, call: RulesCall) -> RulesStart {
        RulesStart {
            call,
            now: NOW,
            limits: RulesLimits {
                max_events: 25_000,
                hook_retention_days: 30.0,
                max_lock_waiters: None,
                max_lock_concurrency: None,
                max_run_end_records: None,
                data_retention_ms: None,
                metadata_retention_ms: None,
            },
            tag: None,
        }
    }

    /// Decides the write in a call session over CBOR bytes, committing
    /// what it asks to commit.
    fn over_bytes(&mut self, start: RulesStart) {
        let mut session = CallSession::new(Format::Cbor);
        let start = CallStart {
            protocol_version: workflow_sdk_rs_protocol::PROTOCOL_VERSION,
            call: start.call,
            now: start.now,
            store: StoreConfig {
                tag: None,
                limits: start.limits,
                conditions: false,
            },
        };
        let mut message = Vec::new();
        cbor::write(&mut message, &start).unwrap();
        let called = Instant::now();
        let mut status = session.start(&message);
        self.core += called.elapsed();
        loop {
            assert_eq!(status, Status::Ok);
            let next: CallNext =
                workflow_sdk_rs_protocol::cbor::from_slice(session.reply()).unwrap();
            let answer = match next {
                CallNext::Read { reads } => StoreAnswer::Records {
                    records: self.answer(&reads).answers,
                },
                CallNext::Commit { commit } => {
                    self.commit(commit.events.len(), black_box(commit.writes));
                    StoreAnswer::Committed
                }
                CallNext::Done { result, .. } => {
                    assert!(result.is_ok(), "{result:?}");
                    return;
                }
            };
            let mut message = Vec::new();
            cbor::write(&mut message, &answer).unwrap();
            let called = Instant::now();
            status = session.send(&message);
            self.core += called.elapsed();
        }
    }

    fn on_machine(&self, start: RulesStart) -> RulesDecision {
        let mut machine = Rules::start(start);
        loop {
            match machine.next() {
                RulesNext::Read { reads } => machine.send(self.answer(reads)).unwrap(),
                RulesNext::Done { .. } => {
                    return machine.into_decision().expect("the machine decided");
                }
            }
        }
    }

    fn answer(&self, reads: &[RulesRead]) -> RulesAnswer {
        let answers = reads
            .iter()
            .map(|read| match read {
                RulesRead::Run { run_id }
                | RulesRead::RunAnyTag { run_id }
                | RulesRead::RunPayloads { run_id } => match self.runs.get(&run_id.0) {
                    Some(record) => RulesRecord::Run {
                        record: Box::new(record.clone()),
                    },
                    None => RulesRecord::None,
                },
                RulesRead::Step { step_id, .. } | RulesRead::StepPayloads { step_id, .. } => {
                    match self.steps.get(&step_id.0) {
                        Some(step) => RulesRecord::Step {
                            step: Box::new(step.clone()),
                        },
                        None => RulesRecord::None,
                    }
                }
                RulesRead::LastSlot { .. } if self.events > 0 => {
                    RulesRecord::Slot { slot: self.events }
                }
                RulesRead::Events { .. } => RulesRecord::Events { events: Vec::new() },
                _ => RulesRecord::None,
            })
            .collect();
        RulesAnswer { answers }
    }

    fn commit(&mut self, events: usize, writes: Vec<RulesWrite>) {
        self.events += events as u64;
        for write in writes {
            match write {
                RulesWrite::PutRun { record } => {
                    self.runs.insert(record.run.run_id.0.clone(), *record);
                }
                RulesWrite::PutStep { step } => {
                    let step = Step {
                        input: None,
                        output: None,
                        error: None,
                        ..*step
                    };
                    self.steps.insert(step.step_id.0.clone(), step);
                }
                write => panic!("unexpected write {write:?}"),
            }
        }
    }
}

fn run_created() -> CreateEventRequest {
    new_event(
        EventKind::RunCreated(RunCreatedData {
            workflow_name: "order".into(),
            deployment_id: "dpl_1".into(),
            input: Payload::from(b"devl[1]".as_slice()),
            ..RunCreatedData::default()
        }),
        "",
    )
}

fn new_event(kind: EventKind, correlation_id: &str) -> CreateEventRequest {
    CreateEventRequest {
        kind,
        correlation_id: correlation_id.into(),
        occurred_at: Some(NOW),
        consumed_through: None,
        spec_version: 11,
    }
}
