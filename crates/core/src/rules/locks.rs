//! Concurrency locks: a port of `@workflow/world`'s `locks.ts`, the rules
//! a World decides lock calls by.
//!
//! Each key's [`LockKeyState`] holds its open calls: held, granted a slot
//! the call has not claimed yet, and queued. A decision reads the state,
//! changes it and reports the slots it handed to queued calls and the calls
//! it ended. A lock tick ([`decide_tick`]) is a decision of no call: the
//! key's housekeeping alone.

use crate::ordered::sort_by_number;
use crate::protocol::event::EventKind;
use crate::protocol::event::{LockAcquiredData, LockCreatedData, LockFailedData};
use crate::protocol::ids::RunId;
use crate::protocol::rules::{
    LockClosedReason as ClosedReason, LockEntry, LockEntryStatus as EntryStatus, LockKeyState,
    LockWake,
};
use crate::protocol::time::Timestamp;
use crate::protocol::world::LockHandoff;

/// The longest lock key, in UTF-8 bytes.
const MAX_LOCK_KEY_BYTES: usize = 512;
/// Keys with this prefix are reserved for the SDK's own libraries.
const RESERVED_KEY_PREFIX: &str = "$";
/// A lease's bounds.
const MIN_LOCK_LEASE_MS: u64 = 60_000;
const MAX_LOCK_LEASE_MS: u64 = 24 * 60 * 60_000;
/// The most calls a key queues, unless the World sets another.
pub const MAX_LOCK_WAITERS: u64 = 100_000;
/// How long a granted call has to claim its slot before it may lose it.
const LOCK_GRANT_GRACE_MS: i64 = 60_000;
/// The backstop of a call near the head of its queue.
const LOCK_NEAR_HEAD_BACKSTOP_MS: i64 = 65_000;
/// How late past its retry a granted call may claim.
const LOCK_RETRY_SLACK_MS: i64 = 5_000;
/// The backstop of a call further back, which grows with its position.
const LOCK_BACKSTOP_MS: i64 = 5 * 60_000;
const LOCK_BACKSTOP_SPREAD: i64 = 1_000;
const LOCK_MAX_BACKSTOP_MS: i64 = 60 * 60_000;
/// The longest a lock tick waits before it runs again while calls wait.
const LOCK_TICK_HEARTBEAT_MS: i64 = LOCK_NEAR_HEAD_BACKSTOP_MS;
/// The longest lock tick ID.
const MAX_LOCK_TICK_ID_LEN: usize = 256;
/// JavaScript's largest safe integer.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// The refusal codes of lock writes that hold on every replay.
pub mod refusal {
    /// The call was already asked for with another key, concurrency or lease.
    pub const REQUEST_MISMATCH: &str = "lock-request-mismatch";
    /// A `lock_acquired` names a slot that holds no `lock_created` of the call.
    pub const ACQUIRED_WITHOUT_CREATED: &str = "lock-acquired-without-lock-created";
    /// A `lock_released` under a token the call never held.
    pub const NOT_HELD: &str = "lock-not-held";
    /// A lock write for a call the run never created.
    pub const CALL_UNKNOWN: &str = "lock-call-unknown";
}

/// What a lock call asks for.
#[derive(Clone, Debug, PartialEq)]
pub struct LockCall {
    pub key: String,
    pub concurrency: u64,
    pub lease_ttl_ms: u64,
}

/// Checks a lock call as `validateLockCall` does.
pub fn validate_lock_call(call: &LockCall, allow_reserved_key: bool) -> Result<(), String> {
    if call.key.is_empty() {
        return Err("lock key must be a non-empty string".into());
    }
    if call.key.len() > MAX_LOCK_KEY_BYTES {
        return Err(format!(
            "lock key is {} bytes, over the limit of {MAX_LOCK_KEY_BYTES}",
            call.key.len()
        ));
    }
    if !allow_reserved_key && call.key.starts_with(RESERVED_KEY_PREFIX) {
        return Err(format!(
            "lock key {} starts with the reserved prefix \"{RESERVED_KEY_PREFIX}\": that namespace is reserved for Workflow SDK libraries. Set {{ allowReservedKey: true }} only if your caller is one.",
            json_string(&utf16_prefix(&call.key, 64))
        ));
    }
    if call.concurrency < 1 || call.concurrency > MAX_SAFE_INTEGER {
        return Err(format!(
            "lock concurrency must be a whole number of at least 1, got {}",
            call.concurrency
        ));
    }
    if !(MIN_LOCK_LEASE_MS..=MAX_LOCK_LEASE_MS).contains(&call.lease_ttl_ms) {
        return Err(format!(
            "lock lease must be from 1 minute to 1 day, got {} ms",
            call.lease_ttl_ms
        ));
    }
    Ok(())
}

/// A call that ended, kept with its run.
#[derive(Clone, Debug, PartialEq)]
pub struct ClosedCall {
    pub run_id: String,
    pub correlation_id: String,
    pub reason: ClosedReason,
    pub fencing_token: Option<u64>,
    pub closed_at_ms: i64,
}

/// Where a call stands after a decision.
#[derive(Clone, Debug, PartialEq)]
pub enum CallState {
    Held {
        fencing_token: u64,
        held_at_ms: i64,
        lease_expires_at_ms: i64,
    },
    Queued {
        retry_at_ms: i64,
    },
    WaitlistFull,
    Closed(ClosedReason),
}

/// What a decision on a key did.
pub struct Decision<R> {
    pub state: LockKeyState,
    pub result: R,
    pub handoffs: Vec<LockHandoff>,
    pub closed: Vec<ClosedCall>,
}

/// A call asking its key for a slot.
pub struct AcquireRequest<'a> {
    pub run_id: &'a str,
    pub correlation_id: &'a str,
    pub concurrency: u64,
    pub lease_ttl_ms: u64,
    pub wake: LockWake,
    pub closed: Option<ClosedCall>,
}

/// A call's own entry, for releases and closes.
pub struct CallRef<'a> {
    pub run_id: &'a str,
    pub correlation_id: &'a str,
    pub closed: Option<ClosedCall>,
}

/// What a release did.
pub enum ReleaseResult {
    Released { released: bool, lease_expired: bool },
    NotHeld,
}

/// `decideLockAcquire`: a call asks its key for a slot, or claims the slot
/// it was handed.
pub fn decide_acquire(
    state: &LockKeyState,
    request: AcquireRequest<'_>,
    now_ms: i64,
    max_waiters: u64,
) -> Decision<CallState> {
    let mut draft = Draft::new(state, now_ms);
    let id = entry_id(request.run_id, request.correlation_id);
    if let Some(own) = draft.state.entries.get(&id)
        && own.status == EntryStatus::Held
        && own.lease_expires_at_ms.unwrap_or(i64::MAX) <= now_ms
    {
        draft.close(&id, ClosedReason::Expired);
    }
    housekeep(&mut draft, Some(&id));
    let ended = draft.closed_of(&id).cloned().or(request.closed);
    if let Some(open) = draft.state.entries.get(&id) {
        if open.status == EntryStatus::Granted {
            draft.hold(&id);
        }
        let result = draft.state_of(&id);
        return draft.decision(result);
    }
    if let Some(ended) = ended {
        return draft.decision(CallState::Closed(ended.reason));
    }
    let mut entry = LockEntry {
        run_id: RunId(request.run_id.into()),
        correlation_id: request.correlation_id.into(),
        status: EntryStatus::Queued,
        concurrency: request.concurrency,
        lease_ttl_ms: request.lease_ttl_ms,
        wake: request.wake,
        seq: None,
        fencing_token: None,
        granted_at_ms: None,
        held_at_ms: None,
        lease_expires_at_ms: None,
        retry_at_ms: None,
    };
    if draft.queue().is_empty() && draft.used() < entry.concurrency as usize {
        draft.state.last_token += 1;
        entry.fencing_token = Some(draft.state.last_token);
        draft.state.entries.insert(id.clone(), entry);
        draft.hold(&id);
        let result = draft.state_of(&id);
        return draft.decision(result);
    }
    if draft.queue().len() as u64 >= max_waiters {
        return draft.decision(CallState::WaitlistFull);
    }
    draft.state.entries.insert(id.clone(), entry);
    draft.enqueue(&id);
    let result = draft.state_of(&id);
    draft.decision(result)
}

/// `decideLockRelease`: gives a held slot back by its fencing token.
pub fn decide_release(
    state: &LockKeyState,
    call: CallRef<'_>,
    fencing_token: u64,
    now_ms: i64,
) -> Decision<ReleaseResult> {
    let mut draft = Draft::new(state, now_ms);
    let id = entry_id(call.run_id, call.correlation_id);
    let ended = draft.closed_of(&id).cloned().or(call.closed);
    let result = match draft.state.entries.get(&id) {
        Some(own) => {
            if own.status == EntryStatus::Held && own.fencing_token == Some(fencing_token) {
                let ran_out = own.lease_expires_at_ms.unwrap_or(i64::MAX) <= now_ms;
                draft.close(
                    &id,
                    if ran_out {
                        ClosedReason::Expired
                    } else {
                        ClosedReason::Released
                    },
                );
                ReleaseResult::Released {
                    released: !ran_out,
                    lease_expired: ran_out,
                }
            } else {
                ReleaseResult::NotHeld
            }
        }
        None => match ended {
            Some(ended)
                if ended.fencing_token == Some(fencing_token)
                    && matches!(ended.reason, ClosedReason::Released | ClosedReason::Expired) =>
            {
                ReleaseResult::Released {
                    released: ended.reason == ClosedReason::Released,
                    lease_expired: ended.reason == ClosedReason::Expired,
                }
            }
            _ => ReleaseResult::NotHeld,
        },
    };
    housekeep(&mut draft, None);
    draft.decision(result)
}

/// `decideLockClose`: ends a call whatever it holds, so an acquire that
/// lands after it takes no slot.
pub fn decide_close(
    state: &LockKeyState,
    call: CallRef<'_>,
    reason: ClosedReason,
    now_ms: i64,
) -> Decision<()> {
    let mut draft = Draft::new(state, now_ms);
    let id = entry_id(call.run_id, call.correlation_id);
    if draft.state.entries.get(&id).is_some() {
        draft.close(&id, reason);
    } else if draft.closed_of(&id).is_none() && call.closed.is_none() {
        draft.closed.push(ClosedCall {
            run_id: call.run_id.into(),
            correlation_id: call.correlation_id.into(),
            reason,
            fencing_token: None,
            closed_at_ms: now_ms,
        });
    }
    housekeep(&mut draft, None);
    draft.decision(())
}

/// A lock tick's decision: the key's housekeeping, after closing the calls
/// in `ended`, whose runs have ended, as reclaimed.
pub fn decide_tick(state: &LockKeyState, ended: &[(String, String)], now_ms: i64) -> Decision<()> {
    let mut draft = Draft::new(state, now_ms);
    for (run_id, correlation_id) in ended {
        draft.close(&entry_id(run_id, correlation_id), ClosedReason::Reclaimed);
    }
    housekeep(&mut draft, None);
    draft.decision(())
}

/// Whether calls of a deployment wait on a key: queued, or granted a slot
/// they have not claimed.
pub fn has_waiters(state: &LockKeyState, deployment_id: &str) -> bool {
    state.entries.iter().any(|entry| {
        entry.status != EntryStatus::Held
            && entry.wake.deployment_id.as_deref().unwrap_or("") == deployment_id
    })
}

/// Whether a key has calls in its queue.
pub fn has_queue(state: &LockKeyState) -> bool {
    state
        .entries
        .iter()
        .any(|entry| entry.status == EntryStatus::Queued)
}

/// When a key's state next changes without a write: the first lease to run
/// out or grant to lapse, within a near-head backstop of `now_ms`, and
/// never before it.
pub fn next_tick_at(state: &LockKeyState, now_ms: i64) -> i64 {
    let mut next = now_ms + LOCK_TICK_HEARTBEAT_MS;
    for entry in &state.entries {
        let due = match entry.status {
            EntryStatus::Held => entry.lease_expires_at_ms,
            EntryStatus::Granted => entry
                .granted_at_ms
                .map(|granted_at| grant_lapses_at(entry, granted_at)),
            EntryStatus::Queued => None,
        };
        if let Some(due) = due {
            next = next.min(due);
        }
    }
    next.max(now_ms)
}

/// Whether a lock tick ID is one the runtime may put in a queue key:
/// `[A-Za-z0-9:_-]{1,256}`, as `isLockTickId` checks.
pub fn valid_tick_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_LOCK_TICK_ID_LEN
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b':' | b'_' | b'-'))
}

/// The `lock_failed` of a call asking for more concurrency than the World
/// accepts.
pub fn concurrency_too_high(call: &LockCall, max_concurrency: u64) -> EventKind {
    let mut kind = failed(call, "concurrency_too_high");
    if let EventKind::LockFailed(data) = &mut kind {
        data.max_concurrency = Some(max_concurrency);
    }
    kind
}

/// `lockStateEventData`: the event a call's state commits.
pub fn event_of(call: &LockCall, state: &CallState) -> EventKind {
    match state {
        CallState::Held {
            fencing_token,
            held_at_ms,
            lease_expires_at_ms,
        } => EventKind::LockAcquired(LockAcquiredData {
            key: Some(call.key.clone()),
            concurrency: Some(call.concurrency),
            lease_ttl_ms: Some(call.lease_ttl_ms),
            fencing_token: Some(*fencing_token),
            held_at: Some(Timestamp(*held_at_ms)),
            lease_expires_at: Some(Timestamp(*lease_expires_at_ms)),
            ..LockAcquiredData::default()
        }),
        CallState::Queued { retry_at_ms } => EventKind::LockCreated(LockCreatedData {
            key: call.key.clone(),
            concurrency: call.concurrency,
            lease_ttl_ms: call.lease_ttl_ms,
            retry_at: Some(Timestamp(*retry_at_ms)),
            ..LockCreatedData::default()
        }),
        CallState::WaitlistFull => failed(call, "waitlist_full"),
        CallState::Closed(reason) => failed(call, reason.as_str()),
    }
}

fn failed(call: &LockCall, reason: &str) -> EventKind {
    EventKind::LockFailed(LockFailedData {
        key: Some(call.key.clone()),
        concurrency: Some(call.concurrency),
        lease_ttl_ms: Some(call.lease_ttl_ms),
        reason: reason.into(),
        ..LockFailedData::default()
    })
}

/// A key's counters and its entries by ID, as a decision changes them.
#[derive(Clone)]
struct KeyState {
    last_token: u64,
    last_seq: u64,
    entries: Entries,
}

/// A key's state while a decision changes it.
struct Draft {
    state: KeyState,
    handoffs: Vec<LockHandoff>,
    closed: Vec<ClosedCall>,
    now_ms: i64,
}

impl Draft {
    fn new(state: &LockKeyState, now_ms: i64) -> Self {
        Draft {
            state: KeyState {
                last_token: state.last_token,
                last_seq: state.last_seq,
                entries: Entries(
                    state
                        .entries
                        .iter()
                        .map(|entry| {
                            (
                                entry_id(&entry.run_id.0, &entry.correlation_id),
                                entry.clone(),
                            )
                        })
                        .collect(),
                ),
            },
            handoffs: Vec::new(),
            closed: Vec::new(),
            now_ms,
        }
    }

    fn decision<R>(self, result: R) -> Decision<R> {
        Decision {
            state: LockKeyState {
                last_token: self.state.last_token,
                last_seq: self.state.last_seq,
                entries: self
                    .state
                    .entries
                    .0
                    .into_iter()
                    .map(|(_, entry)| entry)
                    .collect(),
            },
            result,
            handoffs: self.handoffs,
            closed: self.closed,
        }
    }

    fn closed_of(&self, id: &str) -> Option<&ClosedCall> {
        self.closed
            .iter()
            .find(|call| entry_id(&call.run_id, &call.correlation_id) == id)
    }

    /// The calls holding or handed a slot.
    fn used(&self) -> usize {
        self.state
            .entries
            .values()
            .filter(|entry| matches!(entry.status, EntryStatus::Held | EntryStatus::Granted))
            .count()
    }

    /// The queued calls' IDs, in queue order.
    fn queue(&self) -> Vec<String> {
        let mut queued: Vec<(&String, &LockEntry)> = self
            .state
            .entries
            .iter()
            .filter(|(_, entry)| entry.status == EntryStatus::Queued)
            .collect();
        sort_by_number(&mut queued, |(_, entry)| entry.seq.unwrap_or(0));
        queued.into_iter().map(|(id, _)| id.clone()).collect()
    }

    fn close(&mut self, id: &str, reason: ClosedReason) {
        if let Some(entry) = self.state.entries.remove(id) {
            self.closed.push(ClosedCall {
                run_id: entry.run_id.0,
                correlation_id: entry.correlation_id,
                reason,
                fencing_token: entry.fencing_token,
                closed_at_ms: self.now_ms,
            });
        }
    }

    fn grant(&mut self, id: &str) {
        self.state.last_token += 1;
        let token = self.state.last_token;
        let now_ms = self.now_ms;
        let entry = self.state.entries.get_mut(id).expect("the entry is open");
        entry.status = EntryStatus::Granted;
        entry.fencing_token = Some(token);
        entry.granted_at_ms = Some(now_ms);
        entry.seq = None;
        self.handoffs.push(LockHandoff {
            run_id: entry.run_id.clone(),
            correlation_id: entry.correlation_id.clone(),
            fencing_token: token,
            workflow_name: entry.wake.workflow_name.clone(),
            deployment_id: entry.wake.deployment_id.clone(),
        });
    }

    fn hold(&mut self, id: &str) {
        let now_ms = self.now_ms;
        let entry = self.state.entries.get_mut(id).expect("the entry is open");
        entry.status = EntryStatus::Held;
        entry.held_at_ms = Some(now_ms);
        entry.lease_expires_at_ms = Some(now_ms + entry.lease_ttl_ms as i64);
        entry.granted_at_ms = None;
        entry.retry_at_ms = None;
        if let Some(index) = self
            .handoffs
            .iter()
            .position(|handoff| entry_id(&handoff.run_id.0, &handoff.correlation_id) == id)
        {
            self.handoffs.remove(index);
        }
    }

    fn enqueue(&mut self, id: &str) {
        self.state.last_seq += 1;
        let seq = self.state.last_seq;
        let entry = self.state.entries.get_mut(id).expect("the entry is open");
        entry.status = EntryStatus::Queued;
        entry.seq = Some(seq);
        entry.fencing_token = None;
        entry.granted_at_ms = None;
    }

    fn retry_at(&self, id: &str) -> i64 {
        let entry = &self.state.entries.get(id).expect("the entry is open");
        let queue = self.queue();
        let position = queue.iter().position(|queued| queued == id);
        let backstop =
            self.now_ms + backstop_ms(position.unwrap_or(0) as i64, entry.concurrency as i64);
        if let Some(position) = position
            && (position as u64) < entry.concurrency
        {
            let next_expiry = self
                .state
                .entries
                .values()
                .filter(|entry| entry.status == EntryStatus::Held)
                .map(|entry| entry.lease_expires_at_ms.unwrap_or(i64::MAX))
                .min();
            if let Some(next_expiry) = next_expiry.filter(|expiry| *expiry != i64::MAX) {
                return backstop.min(self.now_ms.max(next_expiry) + 1_000);
            }
        }
        backstop
    }

    fn state_of(&mut self, id: &str) -> CallState {
        let entry = self.state.entries.get(id).expect("the entry is open");
        match entry.status {
            EntryStatus::Held => CallState::Held {
                fencing_token: entry.fencing_token.unwrap_or_default(),
                held_at_ms: entry.held_at_ms.unwrap_or_default(),
                lease_expires_at_ms: entry.lease_expires_at_ms.unwrap_or_default(),
            },
            EntryStatus::Queued => {
                let at = self.retry_at(id);
                if let Some(entry) = self.state.entries.get_mut(id) {
                    entry.retry_at_ms = Some(at);
                }
                CallState::Queued { retry_at_ms: at }
            }
            EntryStatus::Granted => unreachable!("a granted entry is claimed first"),
        }
    }
}

/// Expires held calls whose lease ran out, requeues granted calls that did
/// not claim in time while others wait, and grants the queue's head while
/// slots are free.
fn housekeep(draft: &mut Draft, claiming: Option<&str>) {
    let expired: Vec<String> = draft
        .state
        .entries
        .iter()
        .filter(|(_, entry)| {
            entry.status == EntryStatus::Held
                && entry.lease_expires_at_ms.unwrap_or(i64::MAX) <= draft.now_ms
        })
        .map(|(id, _)| id.clone())
        .collect();
    for id in expired {
        draft.close(&id, ClosedReason::Expired);
    }
    if !draft.queue().is_empty() {
        let lapsed: Vec<String> = draft
            .state
            .entries
            .iter()
            .filter(|(id, entry)| {
                entry.status == EntryStatus::Granted
                    && Some(id.as_str()) != claiming
                    && grace_ran_out(entry, draft.now_ms)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in lapsed {
            draft.enqueue(&id);
        }
    }
    for head in draft.queue() {
        let concurrency = draft.state.entries[&head].concurrency as usize;
        if draft.used() >= concurrency {
            break;
        }
        draft.grant(&head);
    }
}

/// `lockGraceRanOut`: whether a granted call has had its time to claim.
fn grace_ran_out(entry: &LockEntry, now_ms: i64) -> bool {
    let granted_at = entry.granted_at_ms.unwrap_or(now_ms);
    if granted_at + LOCK_GRANT_GRACE_MS > now_ms {
        return false;
    }
    let comes_by = entry
        .retry_at_ms
        .unwrap_or(i64::MAX)
        .min(granted_at + LOCK_NEAR_HEAD_BACKSTOP_MS);
    comes_by + LOCK_RETRY_SLACK_MS <= now_ms
}

/// The first instant [`grace_ran_out`] holds for a call granted at
/// `granted_at`.
fn grant_lapses_at(entry: &LockEntry, granted_at: i64) -> i64 {
    let comes_by = entry
        .retry_at_ms
        .unwrap_or(i64::MAX)
        .min(granted_at + LOCK_NEAR_HEAD_BACKSTOP_MS);
    (comes_by + LOCK_RETRY_SLACK_MS).max(granted_at + LOCK_GRANT_GRACE_MS)
}

/// `lockBackstopMs`: how long a queued call waits before it asks again.
fn backstop_ms(position: i64, concurrency: i64) -> i64 {
    if position < 2 * concurrency.max(1) {
        return LOCK_NEAR_HEAD_BACKSTOP_MS;
    }
    LOCK_MAX_BACKSTOP_MS.min(LOCK_BACKSTOP_MS * (1 + position.max(0) / LOCK_BACKSTOP_SPREAD))
}

/// `lockEntryId`.
fn entry_id(run_id: &str, correlation_id: &str) -> String {
    format!("{run_id}#{correlation_id}")
}

/// A key's entries by ID in the order they were added, as a JavaScript
/// object keeps its keys.
#[derive(Clone, Debug, Default, PartialEq)]
struct Entries(Vec<(String, LockEntry)>);

impl Entries {
    fn get(&self, id: &str) -> Option<&LockEntry> {
        self.0
            .iter()
            .find(|(key, _)| key == id)
            .map(|(_, entry)| entry)
    }

    fn get_mut(&mut self, id: &str) -> Option<&mut LockEntry> {
        self.0
            .iter_mut()
            .find(|(key, _)| key == id)
            .map(|(_, entry)| entry)
    }

    fn insert(&mut self, id: String, entry: LockEntry) {
        match self.get_mut(&id) {
            Some(existing) => *existing = entry,
            None => self.0.push((id, entry)),
        }
    }

    fn remove(&mut self, id: &str) -> Option<LockEntry> {
        let index = self.0.iter().position(|(key, _)| key == id)?;
        Some(self.0.remove(index).1)
    }

    fn iter(&self) -> impl Iterator<Item = (&String, &LockEntry)> {
        self.0.iter().map(|(id, entry)| (id, entry))
    }

    fn values(&self) -> impl Iterator<Item = &LockEntry> {
        self.0.iter().map(|(_, entry)| entry)
    }
}

impl std::ops::Index<&String> for Entries {
    type Output = LockEntry;

    fn index(&self, id: &String) -> &LockEntry {
        self.get(id).expect("the entry is open")
    }
}

/// The first `units` UTF-16 code units of `text`, as `slice(0, units)`
/// takes them.
pub fn utf16_prefix(text: &str, units: usize) -> String {
    let mut taken = 0;
    let mut end = 0;
    for ch in text.chars() {
        let width = ch.len_utf16();
        if taken + width > units {
            break;
        }
        taken += width;
        end += ch.len_utf8();
    }
    text[..end].to_string()
}

/// `JSON.stringify` of a string.
pub fn json_string(text: &str) -> String {
    serde_json::Value::String(text.into()).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request<'a>(run_id: &'a str, concurrency: u64) -> AcquireRequest<'a> {
        AcquireRequest {
            run_id,
            correlation_id: "lock_1",
            concurrency,
            lease_ttl_ms: MIN_LOCK_LEASE_MS,
            wake: LockWake {
                workflow_name: Some("wf".into()),
                ..LockWake::default()
            },
            closed: None,
        }
    }

    #[test]
    fn a_free_key_holds_at_once_and_a_full_one_queues() {
        let first = decide_acquire(
            &LockKeyState::default(),
            request("wrun_a", 1),
            1_000,
            MAX_LOCK_WAITERS,
        );
        assert!(matches!(
            first.result,
            CallState::Held {
                fencing_token: 1,
                ..
            }
        ));
        let second = decide_acquire(&first.state, request("wrun_b", 1), 2_000, MAX_LOCK_WAITERS);
        assert_eq!(
            second.result,
            // A second after the holder's lease ends, before the backstop.
            CallState::Queued {
                retry_at_ms: 1_000 + MIN_LOCK_LEASE_MS as i64 + 1_000
            }
        );
    }

    #[test]
    fn a_release_hands_the_slot_to_the_queue_head() {
        let first = decide_acquire(
            &LockKeyState::default(),
            request("wrun_a", 1),
            1_000,
            MAX_LOCK_WAITERS,
        );
        let second = decide_acquire(&first.state, request("wrun_b", 1), 2_000, MAX_LOCK_WAITERS);
        let released = decide_release(
            &second.state,
            CallRef {
                run_id: "wrun_a",
                correlation_id: "lock_1",
                closed: None,
            },
            1,
            3_000,
        );
        assert!(matches!(
            released.result,
            ReleaseResult::Released {
                released: true,
                lease_expired: false
            }
        ));
        assert_eq!(released.handoffs.len(), 1);
        assert_eq!(released.handoffs[0].run_id.0, "wrun_b");
        assert_eq!(released.handoffs[0].fencing_token, 2);
        let claimed = decide_acquire(
            &released.state,
            request("wrun_b", 1),
            4_000,
            MAX_LOCK_WAITERS,
        );
        assert!(matches!(
            claimed.result,
            CallState::Held {
                fencing_token: 2,
                ..
            }
        ));
        assert!(claimed.handoffs.is_empty());
    }

    #[test]
    fn the_state_keeps_its_entry_order() {
        let first = decide_acquire(
            &LockKeyState::default(),
            request("wrun_b", 2),
            1_000,
            MAX_LOCK_WAITERS,
        );
        let second = decide_acquire(&first.state, request("wrun_a", 2), 1_000, MAX_LOCK_WAITERS);
        let runs: Vec<&str> = second
            .state
            .entries
            .iter()
            .map(|entry| entry.run_id.0.as_str())
            .collect();
        assert_eq!(runs, ["wrun_b", "wrun_a"]);
    }

    #[test]
    fn a_tick_is_next_due_when_a_grant_may_move_on() {
        let first = decide_acquire(
            &LockKeyState::default(),
            request("wrun_a", 1),
            1_000,
            MAX_LOCK_WAITERS,
        );
        let second = decide_acquire(&first.state, request("wrun_b", 1), 2_000, MAX_LOCK_WAITERS);
        let lease_end = 1_000 + MIN_LOCK_LEASE_MS as i64;
        // The holder's lease ends before the heartbeat.
        assert_eq!(next_tick_at(&second.state, 2_000), lease_end);
        assert_eq!(
            next_tick_at(&LockKeyState::default(), 2_000),
            2_000 + LOCK_TICK_HEARTBEAT_MS
        );
        let expired = decide_tick(&second.state, &[], lease_end);
        assert_eq!(expired.handoffs.len(), 1);
        // b was told to come back a second after the lease, and its grant
        // may move on once that and the slack have passed, after the grace.
        let retry_at = lease_end + 1_000;
        assert_eq!(
            next_tick_at(&expired.state, lease_end),
            (retry_at + LOCK_RETRY_SLACK_MS).max(lease_end + LOCK_GRANT_GRACE_MS)
        );
        assert!(has_waiters(&expired.state, ""));
    }

    #[test]
    fn a_tick_closes_the_calls_of_ended_runs_first() {
        let first = decide_acquire(
            &LockKeyState::default(),
            request("wrun_a", 1),
            1_000,
            MAX_LOCK_WAITERS,
        );
        let second = decide_acquire(&first.state, request("wrun_b", 1), 2_000, MAX_LOCK_WAITERS);
        let ticked = decide_tick(&second.state, &[("wrun_a".into(), "lock_1".into())], 3_000);
        assert_eq!(ticked.closed.len(), 1);
        assert_eq!(ticked.closed[0].reason, ClosedReason::Reclaimed);
        assert_eq!(ticked.handoffs[0].run_id.0, "wrun_b");
    }

    #[test]
    fn tick_ids_are_queue_key_safe() {
        assert!(valid_tick_id("lk:abc_DEF-123"));
        assert!(!valid_tick_id(""));
        assert!(!valid_tick_id("lk db"));
        assert!(!valid_tick_id(&"a".repeat(257)));
    }
}
