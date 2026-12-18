//! world-sim over bytes, with the `world-sim` feature: the reference World
//! for hosts that test deliveries without a World of their own.

use std::panic::{AssertUnwindSafe, catch_unwind};

use serde::Serialize;
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::{WorldCall, WorldError, WorldResult};
use workflow_native_world_sim::SimWorld;

use crate::session::{Format, Status, decode, encode};

/// A world-sim World answering encoded World calls.
pub struct WorldSim {
    format: Format,
    world: SimWorld,
    output: Vec<u8>,
}

impl WorldSim {
    /// Returns an empty World whose messages are encoded in `format`.
    pub fn new(format: Format) -> Self {
        WorldSim {
            format,
            world: SimWorld::new(),
            output: Vec::new(),
        }
    }

    /// Answers the encoded `WorldCall` at `input`, made when the World's
    /// clock reads `now`, and writes its answer, `{"ok": WorldResult}` or
    /// `{"err": WorldError}`, to the output.
    pub fn call(&mut self, now: i64, input: &[u8]) -> Status {
        self.output.clear();
        let call: WorldCall = match decode(self.format, input) {
            Ok(call) => call,
            Err(error) => return self.fail(Status::Decode, error),
        };
        let world = &mut self.world;
        let answer = match catch_unwind(AssertUnwindSafe(|| world.call(Timestamp(now), call))) {
            Ok(answer) => answer,
            Err(_) => {
                self.world = SimWorld::new();
                return self.fail(
                    Status::Panic,
                    "world-sim panicked; its runs are lost".into(),
                );
            }
        };
        let answer = match &answer {
            Ok(result) => Answer::Ok(result),
            Err(error) => Answer::Err(error),
        };
        match encode(self.format, &answer, &mut self.output) {
            Ok(()) => Status::Ok,
            Err(error) => self.fail(Status::Decode, error),
        }
    }

    /// Returns the output of the last call.
    pub fn output(&self) -> &[u8] {
        &self.output
    }

    fn fail(&mut self, status: Status, message: String) -> Status {
        self.output = message.into_bytes();
        status
    }
}

/// A World call's answer as it crosses the wire.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
enum Answer<'a> {
    Ok(&'a WorldResult),
    Err(&'a WorldError),
}
