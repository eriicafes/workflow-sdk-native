//! Concurrency locks: a port of `@workflow/world`'s `locks.ts`, the rules
//! a World decides lock calls by.
//!
//! Each key's state ([`LockKeyState`]) holds its open calls: held, granted
//! (handed a slot the call has not claimed yet) and queued. A decision reads
//! the state, changes it and reports the slots it handed to queued calls
//! (`handoffs`) and the calls it ended (`closed`). The state is stored as
//! world-local stores it, as JSON in the `locks` table.

use std::fmt;

use serde::de::{MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use workflow_native_protocol::event::EventKind;
use workflow_native_protocol::event::{LockAcquiredData, LockCreatedData, LockFailedData};
use workflow_native_protocol::ids::RunId;
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::LockHandoff;

/// The longest lock key, in UTF-8 bytes.
pub(crate) const MAX_LOCK_KEY_BYTES: usize = 512;
/// Keys with this prefix are reserved for the SDK's own libraries.
pub(crate) const RESERVED_KEY_PREFIX: &str = "$";
/// A lease's bounds.
pub(crate) const MIN_LOCK_LEASE_MS: u64 = 60_000;
pub(crate) const MAX_LOCK_LEASE_MS: u64 = 24 * 60 * 60_000;
/// The most calls a key queues.
pub(crate) const MAX_LOCK_WAITERS: usize = 100_000;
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
/// JavaScript's largest safe integer.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// The refusal codes of lock writes that hold on every replay.
pub(crate) mod refusal {
    /// The call was already asked for with another key, concurrency or lease.
    pub(crate) const REQUEST_MISMATCH: &str = "lock-request-mismatch";
    /// A `lock_acquired` names a slot that holds no `lock_created` of the call.
    pub(crate) const ACQUIRED_WITHOUT_CREATED: &str = "lock-acquired-without-lock-created";
    /// A `lock_released` under a token the call never held.
    pub(crate) const NOT_HELD: &str = "lock-not-held";
    /// A lock write for a call the run never created.
    pub(crate) const CALL_UNKNOWN: &str = "lock-call-unknown";
}

/// What a lock call asks for.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LockCall {
    pub(crate) key: String,
    pub(crate) concurrency: u64,
    pub(crate) lease_ttl_ms: u64,
}

/// Checks a lock call as `validateLockCall` does.
pub(crate) fn validate_lock_call(call: &LockCall, allow_reserved_key: bool) -> Result<(), String> {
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

/// Where to wake a run handed a slot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LockWake {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) deployment_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) workflow_name: Option<String>,
}

/// An open call on a key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LockEntry {
    run_id: String,
    correlation_id: String,
    status: EntryStatus,
    concurrency: u64,
    lease_ttl_ms: u64,
    wake: LockWake,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fencing_token: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    granted_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    held_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease_expires_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_at_ms: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum EntryStatus {
    Queued,
    Granted,
    Held,
}

/// A key's open calls and counters.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LockKeyState {
    last_token: u64,
    last_seq: u64,
    entries: Entries,
}

/// How a call ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClosedReason {
    Released,
    Expired,
    Reclaimed,
    Withdrawn,
}

impl ClosedReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ClosedReason::Released => "released",
            ClosedReason::Expired => "expired",
            ClosedReason::Reclaimed => "reclaimed",
            ClosedReason::Withdrawn => "withdrawn",
        }
    }

    pub(crate) fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "released" => ClosedReason::Released,
            "expired" => ClosedReason::Expired,
            "reclaimed" => ClosedReason::Reclaimed,
            "withdrawn" => ClosedReason::Withdrawn,
            _ => return None,
        })
    }
}

/// A call that ended, kept with its run.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ClosedCall {
    pub(crate) run_id: String,
    pub(crate) correlation_id: String,
    pub(crate) reason: ClosedReason,
    pub(crate) fencing_token: Option<u64>,
    pub(crate) closed_at_ms: i64,
}

/// Where a call stands after a decision.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum CallState {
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
pub(crate) struct Decision<R> {
    pub(crate) state: LockKeyState,
    pub(crate) result: R,
    pub(crate) handoffs: Vec<LockHandoff>,
    pub(crate) closed: Vec<ClosedCall>,
}

/// A call asking its key for a slot.
pub(crate) struct AcquireRequest<'a> {
    pub(crate) run_id: &'a str,
    pub(crate) correlation_id: &'a str,
    pub(crate) concurrency: u64,
    pub(crate) lease_ttl_ms: u64,
    pub(crate) wake: LockWake,
    pub(crate) closed: Option<ClosedCall>,
}

/// A call's own entry, for releases and closes.
pub(crate) struct CallRef<'a> {
    pub(crate) run_id: &'a str,
    pub(crate) correlation_id: &'a str,
    pub(crate) closed: Option<ClosedCall>,
}

/// What a release did.
pub(crate) enum ReleaseResult {
    Released { released: bool, lease_expired: bool },
    NotHeld,
}

/// `decideLockAcquire`: a call asks its key for a slot, or claims the slot
/// it was handed.
pub(crate) fn decide_acquire(
    state: &LockKeyState,
    request: AcquireRequest<'_>,
    now_ms: i64,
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
        run_id: request.run_id.into(),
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
    if draft.queue().len() >= MAX_LOCK_WAITERS {
        return draft.decision(CallState::WaitlistFull);
    }
    draft.state.entries.insert(id.clone(), entry);
    draft.enqueue(&id);
    let result = draft.state_of(&id);
    draft.decision(result)
}

/// `decideLockRelease`: gives a held slot back by its fencing token.
pub(crate) fn decide_release(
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
pub(crate) fn decide_close(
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

/// `lockStateEventData`: the event a call's state commits.
pub(crate) fn event_of(call: &LockCall, state: &CallState) -> EventKind {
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
        max_concurrency: None,
    })
}

/// A key's state while a decision changes it.
struct Draft {
    state: LockKeyState,
    handoffs: Vec<LockHandoff>,
    closed: Vec<ClosedCall>,
    now_ms: i64,
}

impl Draft {
    fn new(state: &LockKeyState, now_ms: i64) -> Self {
        Draft {
            state: state.clone(),
            handoffs: Vec::new(),
            closed: Vec::new(),
            now_ms,
        }
    }

    fn decision<R>(self, result: R) -> Decision<R> {
        Decision {
            state: self.state,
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
        queued.sort_by_key(|(_, entry)| entry.seq.unwrap_or(0));
        queued.into_iter().map(|(id, _)| id.clone()).collect()
    }

    fn close(&mut self, id: &str, reason: ClosedReason) {
        if let Some(entry) = self.state.entries.remove(id) {
            self.closed.push(ClosedCall {
                run_id: entry.run_id,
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
            run_id: RunId(entry.run_id.clone()),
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

/// A key's entries in the order they were added, as a JavaScript object
/// keeps its keys.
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

impl Serialize for Entries {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (id, entry) in &self.0 {
            map.serialize_entry(id, entry)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for Entries {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EntriesVisitor;

        impl<'de> Visitor<'de> for EntriesVisitor {
            type Value = Entries;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of lock entries")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Entries, A::Error> {
                let mut entries = Vec::new();
                while let Some((id, entry)) = map.next_entry::<String, LockEntry>()? {
                    entries.push((id, entry));
                }
                Ok(Entries(entries))
            }
        }

        deserializer.deserialize_map(EntriesVisitor)
    }
}

/// The first `units` UTF-16 code units of `text`, as `slice(0, units)`
/// takes them.
pub(crate) fn utf16_prefix(text: &str, units: usize) -> String {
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
pub(crate) fn json_string(text: &str) -> String {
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
        let first = decide_acquire(&LockKeyState::default(), request("wrun_a", 1), 1_000);
        assert!(matches!(
            first.result,
            CallState::Held {
                fencing_token: 1,
                ..
            }
        ));
        let second = decide_acquire(&first.state, request("wrun_b", 1), 2_000);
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
        let first = decide_acquire(&LockKeyState::default(), request("wrun_a", 1), 1_000);
        let second = decide_acquire(&first.state, request("wrun_b", 1), 2_000);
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
        let claimed = decide_acquire(&released.state, request("wrun_b", 1), 4_000);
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
    fn the_state_keeps_its_entry_order_as_json() {
        let first = decide_acquire(&LockKeyState::default(), request("wrun_b", 2), 1_000);
        let second = decide_acquire(&first.state, request("wrun_a", 2), 1_000);
        let json = serde_json::to_string(&second.state).unwrap();
        assert!(json.find("wrun_b#").unwrap() < json.find("wrun_a#").unwrap());
        let read: LockKeyState = serde_json::from_str(&json).unwrap();
        assert_eq!(read, second.state);
    }
}
