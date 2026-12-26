//! Checkpoints of a run on the Workflow SDK's QuickJS VM: when a delivery
//! looks for the VM snapshot of its run before it reads the whole log, and
//! whether the log after a snapshot's cursor lets the delivery resume from
//! it, as the SDK's `snapshot-tail.ts` decides.

use std::collections::BTreeMap;

use crate::protocol::event::{Event, JsonValue};
use crate::protocol::sandbox::{QuickJsSettings, WorkflowVm};
use crate::protocol::world::EventLogSnapshot;

/// The snapshot threshold of a QuickJS run that configures none, as the
/// SDK's `DEFAULT_QUICKJS_SNAPSHOT_THRESHOLD`.
pub(crate) const DEFAULT_SNAPSHOT_THRESHOLD: u64 = 1000;

/// What a delivery knows of its run before it reads the log, for
/// [`should_probe`].
pub(crate) struct ProbeContext<'a> {
    /// The host's settings and hints.
    pub(crate) settings: &'a QuickJsSettings,
    /// The host's `WORKFLOW_VM`.
    pub(crate) env_vm: Option<&'a str>,
    /// The engines the host runs.
    pub(crate) supported: &'a [WorkflowVm],
    /// The run's `executionContext`, when the delivery read the run first.
    pub(crate) prefetched: Option<&'a BTreeMap<String, JsonValue>>,
    /// The message starts the run (`runInput`).
    pub(crate) run_input: bool,
    /// The message resumes a hook (`hookInput`).
    pub(crate) hook_input: bool,
    /// The delivery replays again after a divergence.
    pub(crate) recovery: bool,
    /// The delivery restarted in place after run-ahead stopped.
    pub(crate) run_ahead_restarts: u32,
}

/// Whether a delivery looks for the run's snapshot before it reads the
/// whole log, as the SDK's `shouldProbeSnapshotBeforeFullLoad`: on a World
/// that stores snapshots, for a run the process didn't see below its
/// threshold, never for a recovery, a hook resume or a restart in place,
/// with run keys or unencrypted snapshots allowed; then for a run the
/// process saw at its threshold, never for a run's first delivery
/// otherwise, and by the run, else the host's `WORKFLOW_VM` and threshold.
pub(crate) fn should_probe(context: &ProbeContext<'_>) -> bool {
    let settings = context.settings;
    if !settings.world_snapshots || settings.below_threshold {
        return false;
    }
    if context.recovery || context.hook_input || context.run_ahead_restarts > 0 {
        return false;
    }
    if !settings.run_keys && !settings.unencrypted_snapshots {
        return false;
    }
    if context.run_input && !settings.at_threshold {
        return false;
    }
    if settings.at_threshold {
        return true;
    }
    if let Some(execution_context) = context.prefetched {
        let quickjs = super::engine::resolve(execution_context, context.env_vm, context.supported)
            .is_ok_and(|vm| vm == WorkflowVm::Quickjs);
        return quickjs && snapshot_threshold(execution_context, settings).unwrap_or(0) > 0;
    }
    context.env_vm == Some(WorkflowVm::Quickjs.name())
        && env_threshold(settings).is_ok_and(|threshold| threshold != Some(0))
}

/// The run's snapshot threshold, as the SDK's `getSnapshotThreshold`: the
/// run's `snapshotThreshold`, else the host's, else
/// [`DEFAULT_SNAPSHOT_THRESHOLD`]. An invalid value is the SDK's error.
pub(crate) fn snapshot_threshold(
    execution_context: &BTreeMap<String, JsonValue>,
    settings: &QuickJsSettings,
) -> Result<u64, String> {
    if let Some(value) = execution_context.get("snapshotThreshold") {
        return match value {
            JsonValue::Integer(threshold) if *threshold >= 0 => Ok(*threshold as u64),
            JsonValue::Float(threshold) if *threshold >= 0.0 && threshold.fract() == 0.0 => {
                Ok(*threshold as u64)
            }
            _ => Err(format!(
                "Invalid executionContext.snapshotThreshold value: \"{}\". Expected a non-negative integer.",
                super::engine::template_string(value)
            )),
        };
    }
    Ok(env_threshold(settings)?.unwrap_or(DEFAULT_SNAPSHOT_THRESHOLD))
}

/// The host's `WORKFLOW_SNAPSHOT_THRESHOLD`, as the SDK's
/// `getSnapshotThresholdFromEnv`: digits only, unset when empty.
fn env_threshold(settings: &QuickJsSettings) -> Result<Option<u64>, String> {
    let Some(raw) = settings
        .snapshot_threshold
        .as_deref()
        .filter(|raw| !raw.is_empty())
    else {
        return Ok(None);
    };
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    match raw.parse::<u64>() {
        Ok(threshold)
            if raw.bytes().all(|byte| byte.is_ascii_digit()) && threshold <= MAX_SAFE_INTEGER =>
        {
            Ok(Some(threshold))
        }
        _ => Err(format!(
            "Invalid WORKFLOW_SNAPSHOT_THRESHOLD value: \"{raw}\". Expected a non-negative integer (0 disables snapshotting)."
        )),
    }
}

/// Why the log after a snapshot's cursor can't resume the run from the
/// snapshot, as the SDK's `SnapshotTailRejectReason`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TailRejected {
    InvalidCount,
    SnapshotAheadOfLog,
    NonSlotIds,
    Gap,
    ShortTail,
    MarkBelowCursor,
}

impl TailRejected {
    /// The reason as the SDK names it.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::InvalidCount => "invalid_count",
            Self::SnapshotAheadOfLog => "snapshot_ahead_of_log",
            Self::NonSlotIds => "non_slot_ids",
            Self::Gap => "gap",
            Self::ShortTail => "short_tail",
            Self::MarkBelowCursor => "mark_below_cursor",
        }
    }
}

/// Where a snapshot's tail puts the delivery: the log positions it covers,
/// and the events before its first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Tail {
    pub(crate) position: u64,
    pub(crate) restored_events: u64,
}

/// Checks the events read after a snapshot's cursor against the snapshot's
/// `eventCount` and the fence the first page carried, as the SDK's
/// `validateSnapshotTail`: they start no later than the slot after the
/// snapshot, run on without a gap to the fence's `seq` (unless the read
/// stopped at the run's event ceiling), and carry no `consumedThrough`
/// below their first.
pub(crate) fn validate_tail(
    snapshot_events: u64,
    events: &[Event],
    fence: &EventLogSnapshot,
    stopped_at_limit: bool,
) -> Result<Tail, TailRejected> {
    if snapshot_events < 2 {
        return Err(TailRejected::InvalidCount);
    }
    if fence.seq < snapshot_events {
        return Err(TailRejected::SnapshotAheadOfLog);
    }
    let Some(first) = events.first() else {
        if !stopped_at_limit && fence.seq != snapshot_events {
            return Err(TailRejected::Gap);
        }
        return Ok(Tail {
            position: snapshot_events,
            restored_events: snapshot_events,
        });
    };
    let Some(first_slot) = first.event_id.slot() else {
        return Err(TailRejected::NonSlotIds);
    };
    let contiguous = events
        .iter()
        .enumerate()
        .skip(1)
        .all(|(index, event)| event.event_id.slot() == Some(first_slot + index as u64));
    if first_slot > snapshot_events + 1 || !contiguous {
        return Err(TailRejected::Gap);
    }
    let last_slot = first_slot + events.len() as u64 - 1;
    if !stopped_at_limit && last_slot < fence.seq {
        return Err(TailRejected::ShortTail);
    }
    if mark_reaches_below_first(events) {
        return Err(TailRejected::MarkBelowCursor);
    }
    Ok(Tail {
        position: last_slot,
        restored_events: first_slot - 1,
    })
}

/// Whether the first marked event of `events` carries a `consumedThrough`
/// below the slot of their first, as the SDK's `markReachesBelowFirst`.
pub(crate) fn mark_reaches_below_first(events: &[Event]) -> bool {
    let Some(below) = events
        .first()
        .and_then(|event| event.event_id.slot())
        .map(|slot| slot - 1)
    else {
        return false;
    };
    events
        .iter()
        .find_map(|event| event.consumed_through)
        .is_some_and(|mark| mark < below)
}

#[cfg(test)]
mod tests {
    //! The cases of the SDK's `snapshot-tail.test.ts`.

    use super::*;
    use crate::protocol::event::EventKind;
    use crate::protocol::ids::{EventId, RunId};
    use crate::protocol::time::Timestamp;

    fn slot_event(slot: u64, mark: Option<u64>) -> Event {
        Event {
            run_id: RunId("wrun_test".into()),
            event_id: EventId::for_slot(slot),
            kind: EventKind::Noop,
            correlation_id: String::new(),
            created_at: Timestamp(0),
            occurred_at: None,
            resume_id: None,
            spec_version: 0,
            consumed_through: mark,
        }
    }

    fn slots(range: std::ops::RangeInclusive<u64>) -> Vec<Event> {
        range.map(|slot| slot_event(slot, None)).collect()
    }

    fn fence(seq: u64) -> EventLogSnapshot {
        EventLogSnapshot {
            seq,
            seq_in_band: 7,
        }
    }

    fn accepted(position: u64, restored_events: u64) -> Result<Tail, TailRejected> {
        Ok(Tail {
            position,
            restored_events,
        })
    }

    #[test]
    fn validates_tails() {
        use TailRejected::*;
        assert_eq!(
            validate_tail(10, &slots(11..=12), &fence(12), false),
            accepted(12, 10)
        );
        assert_eq!(validate_tail(10, &[], &fence(10), false), accepted(10, 10));
        assert_eq!(
            validate_tail(10, &slots(5..=11), &fence(11), false),
            accepted(11, 4)
        );
        assert_eq!(
            validate_tail(1, &slots(2..=2), &fence(2), false),
            Err(InvalidCount)
        );
        assert_eq!(
            validate_tail(12, &[], &fence(10), false),
            Err(SnapshotAheadOfLog)
        );
        assert_eq!(validate_tail(10, &[], &fence(11), false), Err(Gap));
        assert_eq!(
            validate_tail(10, &slots(12..=12), &fence(12), false),
            Err(Gap)
        );
        let gapped = [slot_event(11, None), slot_event(13, None)];
        assert_eq!(validate_tail(10, &gapped, &fence(13), false), Err(Gap));
        assert_eq!(
            validate_tail(10, &slots(11..=11), &fence(12), false),
            Err(ShortTail)
        );
        assert_eq!(
            validate_tail(10, &slots(11..=11), &fence(12), true),
            accepted(11, 10)
        );
        let mut legacy = slot_event(11, None);
        legacy.event_id = EventId("evnt_legacy_ulid".into());
        assert_eq!(
            validate_tail(10, &[legacy], &fence(11), false),
            Err(NonSlotIds)
        );
        let marked = [slot_event(11, None), slot_event(12, Some(9))];
        assert_eq!(
            validate_tail(10, &marked, &fence(12), false),
            Err(MarkBelowCursor)
        );
    }

    fn context<'a>(
        settings: &'a QuickJsSettings,
        env_vm: Option<&'a str>,
        prefetched: Option<&'a BTreeMap<String, JsonValue>>,
    ) -> ProbeContext<'a> {
        ProbeContext {
            settings,
            env_vm,
            supported: &[WorkflowVm::Node, WorkflowVm::Quickjs],
            prefetched,
            run_input: false,
            hook_input: false,
            recovery: false,
            run_ahead_restarts: 0,
        }
    }

    fn world() -> QuickJsSettings {
        QuickJsSettings {
            world_snapshots: true,
            run_keys: true,
            ..Default::default()
        }
    }

    fn run(pairs: &[(&str, JsonValue)]) -> BTreeMap<String, JsonValue> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect()
    }

    #[test]
    fn probes_as_the_sdk_does() {
        let quickjs = Some("quickjs");
        let at = QuickJsSettings {
            at_threshold: true,
            ..world()
        };
        let no_snapshots = QuickJsSettings {
            world_snapshots: false,
            ..at.clone()
        };
        assert!(!should_probe(&context(&no_snapshots, None, None)));
        let no_keys = QuickJsSettings {
            run_keys: false,
            ..world()
        };
        assert!(!should_probe(&context(&no_keys, quickjs, None)));
        let unencrypted = QuickJsSettings {
            unencrypted_snapshots: true,
            ..no_keys
        };
        assert!(should_probe(&context(&unencrypted, quickjs, None)));
        let below = QuickJsSettings {
            below_threshold: true,
            ..world()
        };
        assert!(!should_probe(&context(&below, quickjs, None)));
        assert!(should_probe(&context(&at, None, None)));
        assert!(should_probe(&context(&world(), quickjs, None)));
        let off = QuickJsSettings {
            snapshot_threshold: Some("0".into()),
            ..world()
        };
        assert!(!should_probe(&context(&off, quickjs, None)));
        assert!(!should_probe(&context(&world(), None, None)));
        let prefetched = run(&[("workflowVm", "quickjs".into())]);
        assert!(should_probe(&context(&world(), None, Some(&prefetched))));
        let disabled = run(&[
            ("workflowVm", "quickjs".into()),
            ("snapshotThreshold", 0i64.into()),
        ]);
        assert!(!should_probe(&context(&world(), None, Some(&disabled))));
        let node = run(&[("workflowVm", "node".into())]);
        assert!(!should_probe(&context(&world(), None, Some(&node))));
        let settings = world();
        for change in [
            |c: &mut ProbeContext<'_>| c.run_input = true,
            |c: &mut ProbeContext<'_>| c.recovery = true,
            |c: &mut ProbeContext<'_>| c.hook_input = true,
            |c: &mut ProbeContext<'_>| c.run_ahead_restarts = 1,
        ] {
            let mut probe = context(&settings, quickjs, None);
            change(&mut probe);
            assert!(!should_probe(&probe));
        }
    }
}
