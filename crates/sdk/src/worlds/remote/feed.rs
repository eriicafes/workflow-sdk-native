//! The client of a server's event feed,
//! `GET {base}/rpc/events.subscribe`.

use std::collections::VecDeque;

use ciborium::value::Value;
use futures_util::StreamExt;
use workflow_sdk_rs_core::protocol::event::Event;
use workflow_sdk_rs_core::protocol::world::WorldError;

use super::world::{End, fill_event, read};
use crate::rpc::transport;
use crate::wire::{self, FrameReader, get, incoming};
use crate::worlds::EventFeed;

/// Returns the feed of a response to the event feed route: its events as
/// they arrive, until an `end` frame, or an error item for an `error` frame
/// or a body cut off without either.
pub(super) fn event_feed(response: reqwest::Response) -> EventFeed {
    struct State {
        response: reqwest::Response,
        read: FeedRead,
        ready: VecDeque<Result<Event, WorldError>>,
        done: bool,
    }
    let state = State {
        response,
        read: FeedRead::default(),
        ready: VecDeque::new(),
        done: false,
    };
    futures_util::stream::unfold(state, |mut state| async move {
        loop {
            if let Some(item) = state.ready.pop_front() {
                return Some((item, state));
            }
            if state.done {
                return None;
            }
            match state.response.chunk().await {
                Ok(Some(bytes)) => {
                    state.ready.extend(state.read.push(&bytes));
                    state.done = state.read.end.is_some();
                }
                Err(error) => {
                    state.done = true;
                    state
                        .ready
                        .push_back(Err(transport(format!("event feed: {error}"))));
                }
                Ok(None) => {
                    state.done = true;
                    state
                        .ready
                        .push_back(Err(transport("the event feed was cut off")));
                }
            }
        }
    })
    .boxed()
}

/// An event feed's frames, read as they arrive.
#[derive(Default)]
pub(crate) struct FeedRead {
    reader: FrameReader,
    /// How the feed ended, once it has.
    pub(crate) end: Option<End>,
}

impl FeedRead {
    /// Reads bytes of the body, and returns the events of the frames they
    /// complete, then the error of an `error` frame or of a frame that
    /// does not decode, which ends the feed. Bytes after the feed ended are
    /// ignored.
    pub(crate) fn push(&mut self, bytes: &[u8]) -> Vec<Result<Event, WorldError>> {
        let mut items = Vec::new();
        if self.end.is_some() {
            return items;
        }
        let frames = match self.reader.push(bytes) {
            Ok(frames) => frames,
            Err(error) => {
                self.end = Some(End::Error);
                items.push(Err(transport(error)));
                return items;
            }
        };
        for frame in frames {
            match frame.kind() {
                "events" => match events(&frame.body) {
                    Ok(events) => items.extend(events.into_iter().map(Ok)),
                    Err(error) => {
                        self.end = Some(End::Error);
                        items.push(Err(error));
                        return items;
                    }
                },
                "end" => {
                    self.end = Some(End::End);
                    return items;
                }
                "error" => {
                    self.end = Some(End::Error);
                    let error = get(&frame.meta, "error").cloned().unwrap_or(Value::Null);
                    items.push(Err(wire::world_error_from(&error)));
                    return items;
                }
                _ => {}
            }
        }
        items
    }
}

/// Reads the events of an `events` frame's body: a CBOR array of events.
fn events(body: &[u8]) -> Result<Vec<Event>, WorldError> {
    match incoming(wire::decode(body).map_err(transport)?, None) {
        Value::Array(items) => items
            .into_iter()
            .map(|item| read(fill_event(item)))
            .collect(),
        _ => Err(transport("an events frame holds no list of events")),
    }
}
