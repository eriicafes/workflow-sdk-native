//! `events.create` and `events.createBatch`: the event writes.

use super::server::{Server, decode, read_resolve_data, refusal};
use crate::wire::{self, Failure, drop_empty, int, integer, map, set, take, text, to_wire};
use crate::worlds::{
    EventResult, EventsCreateBatchInput, ResolveData, World, WorldError, unsupported,
};
use ciborium::value::Value;
use workflow_sdk_rs_core::protocol::SPEC_VERSION;
use workflow_sdk_rs_core::protocol::ids::RunId;

impl Server {
    /// Answers an event write: the event and the entity it changed, or for
    /// a `run_started` of a running run, the run alone.
    pub(super) async fn event_answer(
        &self,
        run_id: &RunId,
        result: Result<EventResult, WorldError>,
        resolve_none: bool,
    ) -> Result<Value, Failure> {
        match result {
            Ok(mut result) => {
                if resolve_none {
                    strip_result(&mut result);
                }
                Ok(event_result(&result))
            }
            Err(error) if error.sentinel == "run_already_started" => {
                let run = self.run(run_id, ResolveData::All).await?;
                Ok(map(vec![("run", to_wire(&run)), ("allocated", int(0))]))
            }
            Err(error) => Err(self.detailed(run_id, error).await),
        }
    }

    /// `events.createBatch`, on a World with batches.
    pub(super) async fn create_batch(&self, mut input: Value) -> Result<Value, Failure> {
        if !self.world.features().create_batch {
            return Err(unsupported("events.createBatch").into());
        }
        if let Some(Value::Array(events)) = take(&mut input, "events") {
            let events = events.into_iter().map(event_write).collect();
            set(&mut input, "events", Value::Array(events));
        }
        let input: EventsCreateBatchInput = decode(input)?;
        let batch = self.world.events().create_batch(input).await?;
        let results = batch
            .results
            .into_iter()
            .map(|item| match item {
                Ok(result) => batch_item(&result),
                Err(error) => batch_failure(refusal(error)),
            })
            .collect();
        let mut value = map(vec![("results", Value::Array(results))]);
        if let Some(allocated) = batch.allocated {
            set(&mut value, "allocated", int(allocated as i64));
        }
        if !batch.events.is_empty() {
            set(&mut value, "events", to_wire(&batch.events));
            set(&mut value, "hasMore", Value::Bool(batch.has_more));
        }
        Ok(value)
    }
}

/// An event write's result as the RPC answers it: what the World returned,
/// with `hasMore` only beside the events it returns.
fn event_result(result: &EventResult) -> Value {
    let mut value = to_wire(result);
    take(&mut value, "hasMore");
    if !result.events.is_empty() {
        set(&mut value, "hasMore", Value::Bool(result.has_more));
    }
    value
}

/// A batch item that was written.
fn batch_item(result: &EventResult) -> Value {
    let mut value = map(vec![
        ("status", int(200)),
        ("event", to_wire(&result.event)),
    ]);
    if let Some(run) = &result.run {
        set(&mut value, "run", to_wire(run));
    }
    if let Some(step) = &result.step {
        set(&mut value, "step", to_wire(step));
    }
    if let Some(wait) = &result.wait {
        set(&mut value, "wait", to_wire(wait));
    }
    if let Some(hook) = &result.hook {
        set(&mut value, "hook", to_wire(hook));
    }
    value
}

/// A batch item that was refused: the error a single write would have
/// failed with, and its status and code.
fn batch_failure(failure: Failure) -> Value {
    let error = wire::rpc_error(&failure);
    let code = text(&error, "sdkCode")
        .or(text(&error, "code"))
        .unwrap_or("internal")
        .to_owned();
    map(vec![
        ("status", int(i64::from(wire::status(&failure.error)))),
        ("error", Value::Text(code)),
        ("message", Value::Text(failure.error.message.clone())),
        ("failure", error),
    ])
}

/// Leaves out the payloads of an event write's result.
fn strip_result(result: &mut EventResult) {
    if let Some(event) = &mut result.event {
        event.strip_data();
    }
    for event in &mut result.events {
        event.strip_data();
    }
    if let Some(run) = &mut result.run {
        run.strip_data();
    }
    if let Some(step) = &mut result.step {
        step.strip_data();
    }
    if let Some(hook) = &mut result.hook {
        hook.strip_data();
    }
}

/// Reads an event write, whose missing spec version is the current one.
pub(super) fn event_write(mut event: Value) -> Value {
    if integer(&event, "specVersion").unwrap_or(0) == 0 {
        set(&mut event, "specVersion", int(i64::from(SPEC_VERSION)));
    }
    event
}

/// Reads an event write's options, dropping what is empty.
pub(super) fn event_options(mut options: Value) -> Value {
    drop_empty(
        &mut options,
        &["resumeId", "resumePayloadDigest", "sinceCursor"],
    );
    read_resolve_data(&mut options);
    options
}
