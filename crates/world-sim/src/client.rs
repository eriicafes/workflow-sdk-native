//! The client calls: `@workflow/world-sim`'s list and read methods and its
//! in-memory streamer.

use workflow_native_protocol::client::{
    ClientCall, ClientResult, EventLogSnapshot, EventsPage, Page, Pagination, SortOrder,
    StreamChunk, StreamChunksPage, StreamInfo,
};
use workflow_native_protocol::event::Event;
use workflow_native_protocol::ids::RunId;
use workflow_native_protocol::payload::Payload;
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::WorldError;

use crate::{DEFAULT_PAGE_LIMIT, SimWorld, cursor, errors};

/// The page size of `streams.getChunks` when the call names none.
const DEFAULT_CHUNK_LIMIT: u32 = 100;

/// The most chunks `streams.getChunks` returns.
const MAX_CHUNK_LIMIT: u32 = 1000;

/// A run's stream: its chunks and whether it is closed.
#[derive(Clone, Debug)]
pub(crate) struct SimStream {
    run_id: RunId,
    name: String,
    chunks: Vec<Payload>,
    closed: bool,
}

impl SimWorld {
    /// Answers a client call, as `@workflow/world-sim`'s store and streamer
    /// answer it. It serves every call but `runs.setAttributes`,
    /// `runs.deleteDataMany` and the analytics calls, which world-sim has
    /// no methods for. `streams.getChunks` answers at once; it never waits.
    pub fn client_call(&mut self, call: ClientCall) -> Result<ClientResult, WorldError> {
        match call {
            ClientCall::RunsList(input) => {
                let runs = self
                    .runs
                    .values()
                    .filter(|run| {
                        input
                            .workflow_name
                            .as_deref()
                            .is_none_or(|name| name.is_empty() || run.workflow_name == name)
                    })
                    .filter(|run| {
                        input
                            .status
                            .as_ref()
                            .is_none_or(|statuses| statuses.contains(&run.status))
                    })
                    .map(|run| self.counted(run.clone()))
                    .collect();
                let mut page = paginate(runs, &input.pagination, SortOrder::Desc, |run| {
                    (run.created_at, run.run_id.as_str())
                });
                if input.resolve_data.is_none() {
                    page.data.iter_mut().for_each(|run| run.strip_data());
                }
                Ok(ClientResult::Runs(page))
            }
            ClientCall::StepsGet(input) => {
                let mut step = self
                    .steps
                    .get(&(input.run_id, input.step_id.clone()))
                    .cloned()
                    .ok_or_else(|| {
                        errors::world_error(format!("Step \"{}\" not found", input.step_id))
                    })?;
                if input.resolve_data.is_none() {
                    step.strip_data();
                }
                Ok(ClientResult::Step(Box::new(step)))
            }
            ClientCall::StepsList(input) => {
                let steps = self
                    .steps
                    .values()
                    .filter(|step| step.run_id == input.run_id)
                    .cloned()
                    .collect();
                let mut page = paginate(steps, &input.pagination, SortOrder::Desc, |step| {
                    (step.created_at, step.step_id.as_str())
                });
                if input.resolve_data.is_none() {
                    page.data.iter_mut().for_each(|step| step.strip_data());
                }
                Ok(ClientResult::Steps(page))
            }
            ClientCall::EventsList(input) => {
                // Read before the page, as the store does.
                let snapshot = EventLogSnapshot {
                    event_count: self.events_for(&input.run_id).count() as u64,
                    in_band_count: self.read_seq_in_band(&input.run_id),
                };
                let events = self.events_for(&input.run_id).cloned().collect();
                let mut page = paginate(events, &input.pagination, SortOrder::Asc, event_key);
                if input.resolve_data.is_none() {
                    page.data.iter_mut().for_each(Event::strip_data);
                }
                Ok(ClientResult::Events(EventsPage {
                    data: page.data,
                    cursor: page.cursor,
                    has_more: page.has_more,
                    snapshot: Some(snapshot),
                    max_events: None,
                }))
            }
            ClientCall::EventsListByCorrelationId(input) => {
                // world-sim matches the correlation ID across every run.
                let events = self
                    .events
                    .iter()
                    .filter(|event| event.correlation_id == input.correlation_id)
                    .cloned()
                    .collect();
                let mut page = paginate(events, &input.pagination, SortOrder::Asc, event_key);
                if input.resolve_data.is_none() {
                    page.data.iter_mut().for_each(Event::strip_data);
                }
                Ok(ClientResult::CorrelatedEvents(page))
            }
            ClientCall::HooksGet(input) => {
                // world-sim's hooks.get returns the metadata whatever the
                // call resolves.
                let hook = self
                    .hooks
                    .get(&input.hook_id)
                    .cloned()
                    .ok_or_else(errors::hook_not_found)?;
                Ok(ClientResult::Hook(Box::new(hook)))
            }
            ClientCall::HooksList(input) => {
                let hooks = self
                    .hooks
                    .values()
                    .filter(|hook| {
                        input.run_id.as_ref().is_none_or(|run_id| {
                            run_id.as_str().is_empty() || hook.run_id == *run_id
                        })
                    })
                    .cloned()
                    .collect();
                Ok(ClientResult::Hooks(paginate(
                    hooks,
                    &input.pagination,
                    SortOrder::Desc,
                    |hook| (hook.created_at, hook.hook_id.as_str()),
                )))
            }
            ClientCall::StreamsClose(stream) => {
                self.stream(&stream.run_id, &stream.name).closed = true;
                Ok(ClientResult::Done)
            }
            ClientCall::StreamsGetChunks(input) => {
                let stream = self.stream(&input.run_id, &input.name);
                let limit = input
                    .limit
                    .unwrap_or(DEFAULT_CHUNK_LIMIT)
                    .clamp(1, MAX_CHUNK_LIMIT) as usize;
                let from = match &input.cursor {
                    Some(cursor) => chunk_cursor(cursor),
                    None => match input.start_index.unwrap_or(0) {
                        start if start < 0 => stream
                            .chunks
                            .len()
                            .saturating_sub(start.unsigned_abs() as usize),
                        start => start as usize,
                    },
                };
                let data: Vec<StreamChunk> = stream
                    .chunks
                    .iter()
                    .enumerate()
                    .skip(from)
                    .take(limit)
                    .map(|(index, data)| StreamChunk {
                        index: index as u64,
                        data: data.clone(),
                    })
                    .collect();
                let next = from + data.len();
                let has_more = next < stream.chunks.len();
                Ok(ClientResult::StreamChunks(StreamChunksPage {
                    data,
                    cursor: has_more.then(|| next.to_string()),
                    has_more,
                    done: stream.closed,
                }))
            }
            ClientCall::StreamsGetInfo(stream) => {
                let stream = self.stream(&stream.run_id, &stream.name);
                Ok(ClientResult::StreamInfo(StreamInfo {
                    tail_index: stream.chunks.len() as i64 - 1,
                    done: stream.closed,
                }))
            }
            ClientCall::StreamsList(run) => Ok(ClientResult::StreamNames(
                self.streams
                    .iter()
                    .filter(|stream| stream.run_id == run.run_id)
                    .map(|stream| stream.name.clone())
                    .collect(),
            )),
            other => Err(errors::unimplemented(other.method())),
        }
    }

    /// Appends chunks to a run's stream, as `streams.writeMulti` does.
    pub(crate) fn write_stream(&mut self, run_id: &RunId, name: &str, chunks: Vec<Payload>) {
        self.stream(run_id, name).chunks.extend(chunks);
    }

    /// A run's stream, created empty on first use as the streamer creates
    /// one on any access.
    fn stream(&mut self, run_id: &RunId, name: &str) -> &mut SimStream {
        let at = match self
            .streams
            .iter()
            .position(|stream| stream.run_id == *run_id && stream.name == name)
        {
            Some(at) => at,
            None => {
                self.streams.push(SimStream {
                    run_id: run_id.clone(),
                    name: name.to_owned(),
                    chunks: Vec::new(),
                    closed: false,
                });
                self.streams.len() - 1
            }
        };
        &mut self.streams[at]
    }
}

/// The store's `paginate`: sorts by creation time then ID, in the order
/// asked or `default_order`, skips to after the cursor and cuts a page. The
/// cursor is the last item's, on every page that has one.
fn paginate<T>(
    mut items: Vec<T>,
    pagination: &Pagination,
    default_order: SortOrder,
    key: impl Fn(&T) -> (Timestamp, &str),
) -> Page<T> {
    let order = pagination.sort_order.unwrap_or(default_order);
    items.sort_by(|a, b| match order {
        SortOrder::Asc => key(a).cmp(&key(b)),
        SortOrder::Desc => key(b).cmp(&key(a)),
    });
    if let Some(cursor) = pagination.cursor.as_deref().filter(|c| !c.is_empty()) {
        let (time, id) = cursor::decode(cursor);
        items.retain(|item| {
            let (at, item_id) = key(item);
            let Some(time) = time else { return false };
            match (order, id) {
                (SortOrder::Asc, Some(id)) if at == time => item_id > id,
                (SortOrder::Desc, Some(id)) if at == time => item_id < id,
                (SortOrder::Asc, _) => at > time,
                (SortOrder::Desc, _) => at < time,
            }
        });
    }
    let limit = pagination.limit.unwrap_or(DEFAULT_PAGE_LIMIT) as usize;
    let has_more = items.len() > limit;
    items.truncate(limit);
    let cursor = items.last().map(|last| {
        let (at, id) = key(last);
        cursor::encode(at, id)
    });
    Page {
        data: items,
        cursor,
        has_more,
        page_info: None,
    }
}

fn event_key(event: &Event) -> (Timestamp, &str) {
    (event.created_at, event.event_id.as_str())
}

/// The position a chunk cursor names, as the streamer reads it: a whole
/// number past 0, or 0.
fn chunk_cursor(cursor: &str) -> usize {
    match cursor.trim().parse::<f64>() {
        Ok(position) if position.is_finite() && position > 0.0 => position.floor() as usize,
        _ => 0,
    }
}
