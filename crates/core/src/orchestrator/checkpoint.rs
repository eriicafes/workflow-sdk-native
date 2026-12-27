//! Checkpoints of a run on the Workflow SDK's QuickJS VM: when a delivery
//! looks for the VM snapshot of its run before it reads the whole log, and
//! whether the log after a snapshot's cursor lets the delivery resume from
//! it, as the SDK's `snapshot-tail.ts` decides.

use std::collections::{BTreeMap, HashSet};

use super::{OrchestratorDelivery, State};
use crate::delivery::{Action, retry};
use crate::protocol::client::{EventsListByCorrelationIdInput, Pagination};
use crate::protocol::event::{Event, EventKind, JsonValue};
use crate::protocol::ids::EventId;
use crate::protocol::sandbox::{
    CheckpointCapture, CheckpointDone, CheckpointLoad, CheckpointSource, CheckpointTelemetry,
    QuickJsSettings, SandboxOperation, SandboxResult, WorkflowVm,
};
use crate::protocol::status::Status;
use crate::protocol::time::Timestamp;
use crate::protocol::worker::LogLevel;
use crate::protocol::world::{
    EventLogSnapshot, WorldCall, WorldError, WorldErrorCode, WorldResult,
};

/// What a delivery knows and decides of the checkpoints of its run's
/// workflow on the SDK's QuickJS VM.
#[derive(Default)]
pub(super) struct Checkpoints {
    /// The delivery looked for a checkpoint as it set the run up.
    setup_done: bool,
    /// The delivery looked for a stored checkpoint after it read the whole
    /// log, as the SDK's QuickJS orchestrator does when its setup didn't.
    looked_after_load: bool,
    /// The load in flight was asked after the whole log was read.
    loading_after_load: bool,
    /// What the look for a stored snapshot found when the delivery didn't
    /// restore from it, as the SDK's `snapshotAlreadyProbed`: whether one
    /// is stored, and why it wasn't used.
    probed: Option<(bool, Option<String>)>,
    /// A snapshot may be stored for the run (`snapshotStored`).
    stored: bool,
    /// The read of the log after a checkpoint's cursor in flight.
    pub(super) tail: Option<TailRead>,
    /// The checkpoint the next boot restores from.
    restore: Option<CheckpointSource>,
    /// The checkpoint the delivery restored from.
    restored: Option<CheckpointSource>,
    /// The delivery reads whole logs and boots from the run's start for
    /// the rest of it.
    off: bool,
    /// The correlations the delivery read the events before its checkpoint
    /// of.
    looked_up: HashSet<String>,
    /// The events the workflow consumed since a snapshot was last stored
    /// (`eventsProcessedSinceSnapshot`).
    fed_since: u64,
    /// The highest slot the delivery handed the workflow.
    fed_through: Option<u64>,
    /// The workflow suspended at its last replay.
    suspended: bool,
    /// The delivery found the run ended.
    found_ended: bool,
    /// Drop the parked heap as the delivery ends.
    evict: bool,
    /// Why the delivery couldn't restore from the parked heap.
    parked_miss: Option<String>,
    /// Why the delivery didn't restore from a stored snapshot.
    fallback: Option<String>,
    /// The delivery restores from the snapshot it found once it read the
    /// whole log.
    loaded_after_load: bool,
    /// The delivery hands the workflow its own writes before it ends with
    /// this outcome, so the heap it captures consumed them.
    final_feed: Option<crate::protocol::worker::DeliveryOutcome>,
    /// The delivery handed the workflow its own writes before it ended.
    fed_final: bool,
    /// The delivery ends on an error, so it captures nothing.
    threw: bool,
    /// The engine couldn't restore the parked heap the delivery handed it.
    offered_parked: bool,
    /// The delivery loads the run's snapshot only as the SDK does, and
    /// doesn't use it.
    ignore_load: bool,
    /// The highest position a restored workflow consumed an event with no
    /// `consumedThrough` mark at (the SDK's `consumedUnmarkedSlot`).
    consumed_unmarked: u64,
    /// The sleeps of a restored workflow created before its checkpoint's
    /// cursor, which the log the delivery read doesn't hold: the SDK's
    /// QuickJS orchestrator completes them from its VM's pending
    /// operations.
    pub(super) restored_waits: Vec<super::timers::OpenWait>,
}

impl OrchestratorDelivery {
    /// The delivery restores, or restored, its workflow from the heap the
    /// process holds parked.
    pub(super) fn restoring_parked(&self) -> bool {
        self.checkpoint.restore == Some(CheckpointSource::Parked)
            || self.checkpoint.restored == Some(CheckpointSource::Parked)
    }
}

impl Checkpoints {
    /// The events the checkpoint holds whose log after its cursor the
    /// delivery reads.
    pub(super) fn tail_events(&self) -> u64 {
        self.tail.as_ref().map_or(0, |tail| tail.event_count)
    }
}

/// A read of the log after a checkpoint's cursor.
pub(super) struct TailRead {
    source: CheckpointSource,
    event_count: u64,
    /// Why a parked heap read for can't be restored, which the delivery
    /// reports once the read is in, as the SDK reports a parked heap of
    /// another engine only after its tail read.
    unusable: Option<String>,
}

/// The events before a restored checkpoint the delivery reads of the
/// operations the workflow holds open.
pub(super) struct Hydrating {
    /// Where the workflow stopped.
    result: SandboxResult,
    /// The correlation each call in flight reads, and the events read.
    reading: Vec<String>,
    events: Vec<Event>,
}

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

impl OrchestratorDelivery {
    /// The run whose checkpoint the host loads.
    pub(crate) fn checkpoint_run(&self) -> &crate::protocol::entities::Run {
        self.run()
    }

    /// The host's QuickJS settings, for a run on QuickJS.
    fn quickjs(&self) -> Option<&QuickJsSettings> {
        self.start
            .quickjs
            .as_ref()
            .filter(|_| self.engine() == Ok(WorkflowVm::Quickjs))
    }

    /// The run's snapshot threshold, whatever the World stores, as the
    /// SDK's `getSnapshotThresholdForHandler`: 0 when invalid, with the
    /// SDK's warning.
    fn configured_threshold(&mut self) -> u64 {
        let Some(settings) = self.quickjs() else {
            return 0;
        };
        match snapshot_threshold(&self.run().execution_context, settings) {
            Ok(threshold) => threshold,
            Err(message) => {
                let run_id = self.message.run_id.0.clone();
                let mut record = self.run_log(
                    LogLevel::Warn,
                    "QuickJS runtime: invalid snapshot threshold, snapshotting disabled",
                    vec![("message", message.clone().into())],
                );
                record.attributes.remove("workflowName");
                record
                    .attributes
                    .insert("workflowRunId".into(), run_id.into());
                record.once = Some(format!("snapshot-threshold:{message}"));
                if !self.logs.iter().any(|known| known.once == record.once) {
                    self.log(record);
                }
                0
            }
        }
    }

    /// The threshold the delivery stores snapshots at: the run's, on a
    /// World that stores snapshots, for a run with a key unless unencrypted
    /// snapshots are allowed; 0 otherwise.
    fn handler_threshold(&mut self) -> u64 {
        let unencrypted = self
            .start
            .quickjs
            .as_ref()
            .is_some_and(|settings| settings.unencrypted_snapshots);
        if self.keys.is_none() && !unencrypted {
            return 0;
        }
        self.policy_threshold()
    }

    /// The run's snapshot threshold on a World that stores snapshots, 0
    /// on any other.
    fn policy_threshold(&mut self) -> u64 {
        if !self
            .quickjs()
            .is_some_and(|settings| settings.world_snapshots)
        {
            return 0;
        }
        self.configured_threshold()
    }

    /// The log positions the workflow consumed: those a checkpoint
    /// restored and the events read after it.
    fn total_events(&self) -> u64 {
        self.log.positions()
    }

    /// Whether the delivery's next load of the run reads its log whole,
    /// with no checkpoint looked for first.
    pub(super) fn reads_whole_log(&self) -> bool {
        let looks = self.start.quickjs.is_some()
            && !self.checkpoint.setup_done
            && !self.checkpoint.off
            && self.message.run_input.is_none();
        !looks && self.log.base.is_none()
    }

    /// Looks for a checkpoint to restore from as the delivery sets the run
    /// up, as the SDK's delivery does before it reads the whole log: the
    /// heap the process holds parked, else the snapshot the World stores
    /// when the SDK's `shouldProbeSnapshotBeforeFullLoad` says to look.
    /// `None` reads the whole log.
    pub(super) fn look_for_checkpoint(&mut self) -> Option<Action> {
        if self.checkpoint.setup_done || self.checkpoint.off {
            return None;
        }
        self.checkpoint.setup_done = true;
        let settings = self.start.quickjs.clone()?;
        let quickjs = self.engine() == Ok(WorkflowVm::Quickjs);
        let running = quickjs && self.run().status == Status::Running;
        let message = &self.message;
        let parked_allowed = self.divergences.is_empty()
            && message.run_input.is_none()
            && message.hook_input.is_none()
            && !message.recovery;
        if let Some(parked) = settings.parked.as_ref().filter(|_| parked_allowed) {
            // In the SDK's order: metadata, then the run, then the engine
            // that captured the heap.
            let invalid = parked.unusable.as_deref() == Some("invalid_metadata")
                || parked.events_cursor.is_empty()
                || parked.event_count < 2;
            let miss = if invalid {
                Some("invalid_metadata".to_owned())
            } else if !running {
                Some("not_applicable".to_owned())
            } else {
                None
            };
            if let Some(reason) = miss {
                self.parked_miss(&reason);
                return None;
            }
            return Some(self.read_tail(
                CheckpointSource::Parked,
                parked.events_cursor.clone(),
                parked.event_count,
                parked.unusable.clone(),
            ));
        }
        // The SDK's runtime reads the run of a message stamped with no spec
        // version before it routes it (`resolveRunSpec`), and decides on
        // that run; a stamped message on the host's environment.
        let stamped = [
            message.run_input.as_ref().map(|input| input.spec_version),
            message
                .run_context
                .as_ref()
                .map(|context| context.spec_version),
            Some(message.run_spec_version),
        ]
        .into_iter()
        .flatten()
        .any(|spec| spec != 0);
        let run = self.run();
        let probe = ProbeContext {
            settings: &settings,
            env_vm: self.start.workflow_vm.as_deref(),
            supported: &self.start.workflow_vms,
            prefetched: (!stamped).then_some(&run.execution_context),
            run_input: message.run_input.is_some(),
            hook_input: message.hook_input.is_some(),
            recovery: message.recovery,
            run_ahead_restarts: self.run_ahead_restarts,
        };
        if !self.divergences.is_empty() || !should_probe(&probe) {
            return None;
        }
        // The SDK loads the snapshot beside its read of the run, and uses it
        // only for a running run on QuickJS that snapshots.
        self.checkpoint.ignore_load = !running || self.configured_threshold() == 0;
        self.checkpoint.loading_after_load = false;
        self.state = State::LoadCheckpoint;
        Some(Action::LoadCheckpoint(WorkflowVm::Quickjs))
    }

    /// Looks for the run's stored snapshot once the delivery read the
    /// whole log, as the SDK's QuickJS orchestrator does when its setup
    /// didn't: before the delivery's first boot, for a run that has
    /// consumed more than its start and reached its threshold.
    fn look_after_load(&mut self) -> Option<Action> {
        if self.checkpoint.looked_after_load
            || self.checkpoint.off
            || self.checkpoint.probed.is_some()
            || self.checkpoint.restore.is_some()
            || (self.sandbox_booted && !self.restart)
        {
            return None;
        }
        self.checkpoint.looked_after_load = true;
        let settings = self.quickjs()?.clone();
        if !settings.world_snapshots
            || (!settings.run_keys && !settings.unencrypted_snapshots)
            || self.divergence_report.is_some()
            || self.turbo
            || settings.below_threshold
            || self.log.restored > 0
        {
            return None;
        }
        let first = self.log.events.iter().all(|event| {
            matches!(
                event.kind,
                EventKind::RunCreated(_) | EventKind::RunStarted(_)
            )
        });
        let threshold = self.configured_threshold();
        if threshold == 0 || first || (self.log.events.len() as u64) < threshold {
            return None;
        }
        self.checkpoint.loading_after_load = true;
        self.state = State::LoadCheckpoint;
        Some(Action::LoadCheckpoint(WorkflowVm::Quickjs))
    }

    /// Takes what the host found of the run's stored snapshot.
    pub(crate) fn on_checkpoint_loaded(
        &mut self,
        now: Timestamp,
        result: CheckpointLoad,
    ) -> Action {
        let after_load = std::mem::take(&mut self.checkpoint.loading_after_load);
        let result = if std::mem::take(&mut self.checkpoint.ignore_load) {
            self.checkpoint.probed = None;
            return self.read_log();
        } else {
            result
        };
        match result {
            CheckpointLoad::Missing => self.checkpoint.probed = Some((false, None)),
            CheckpointLoad::Unusable { stored, reason } => {
                self.checkpoint.stored |= stored;
                self.checkpoint.probed = Some((stored, reason));
            }
            CheckpointLoad::Loaded {
                events_cursor,
                event_count,
            } => {
                self.checkpoint.stored = true;
                if !after_load {
                    return self.read_tail(
                        CheckpointSource::Storage,
                        events_cursor,
                        event_count,
                        None,
                    );
                }
                // The log holds the snapshot's events: the workflow is
                // handed the rest, unless an event after them was consumed
                // before one the snapshot holds.
                let aligned = (event_count as usize) <= self.log.events.len()
                    && self.log.events[..(event_count as usize + 1).min(self.log.events.len())]
                        .iter()
                        .enumerate()
                        .all(|(index, event)| event.event_id.slot() == Some(index as u64 + 1));
                if !aligned {
                    self.checkpoint.probed = Some((true, None));
                } else if mark_reaches_below_first(&self.log.events[event_count as usize..]) {
                    self.mark_below_cursor(&events_cursor);
                    self.checkpoint.probed = Some((true, Some("mark_below_cursor".into())));
                } else {
                    // The delivery goes on as if it had read the log after
                    // the snapshot's cursor.
                    self.log.cut(event_count, events_cursor);
                    self.checkpoint.loaded_after_load = true;
                    self.checkpoint.restore = Some(CheckpointSource::Storage);
                }
            }
        }
        if after_load {
            return self.replay(now);
        }
        self.read_log()
    }

    /// Reads the log after a checkpoint's cursor, with the fence its first
    /// page carries.
    fn read_tail(
        &mut self,
        source: CheckpointSource,
        cursor: String,
        event_count: u64,
        unusable: Option<String>,
    ) -> Action {
        self.checkpoint.tail = Some(TailRead {
            source,
            event_count,
            unusable,
        });
        self.log = Log0::tail(cursor);
        self.read_log()
    }

    /// Takes the read of the log after a checkpoint's cursor once it is
    /// whole: restores from the checkpoint when the read is its tail, as the
    /// SDK's `validateSnapshotTail` decides, and reads the whole log
    /// otherwise. `None` when no such read was in flight.
    pub(super) fn tail_read(&mut self) -> Option<Action> {
        let tail = self.checkpoint.tail.take()?;
        let cursor = self.log.base.clone().unwrap_or_default();
        let checked = match self.log.fence {
            None => Err("missing_fence_snapshot"),
            Some(_) if tail.unusable.is_some() => Err(tail.unusable.as_deref().unwrap_or_default()),
            Some(fence) => validate_tail(
                tail.event_count,
                &self.log.events,
                &fence,
                self.stopped_at_limit,
            )
            .map_err(TailRejected::as_str),
        };
        match checked {
            Ok(accepted) => {
                self.log.restored = accepted.restored_events;
                self.log.through = self.log.positions();
                self.checkpoint.restore = Some(tail.source);
                if tail.source == CheckpointSource::Storage {
                    self.checkpoint.stored = true;
                }
                None
            }
            Err(reason) => {
                match tail.source {
                    CheckpointSource::Parked => self.parked_miss(reason),
                    CheckpointSource::Storage => {
                        if reason == TailRejected::MarkBelowCursor.as_str() {
                            self.mark_below_cursor(&cursor);
                        } else {
                            let record = self.snapshot_log(
                                LogLevel::Warn,
                                "QuickJS runtime: snapshot tail failed integrity check, falling back to full replay",
                                vec![
                                    ("reason", reason.into()),
                                    ("eventsCursor", cursor.clone().into()),
                                ],
                            );
                            self.log(record);
                        }
                        self.checkpoint.probed = Some((true, Some(reason.to_owned())));
                    }
                }
                self.log = Log0::default();
                Some(self.read_log())
            }
        }
    }

    /// Takes a refused read of the log after a checkpoint's cursor: a
    /// cursor the World rejects (400) reads the whole log, as the SDK's
    /// `shouldRetryWithoutEventCursor` decides; any other refusal retries
    /// the delivery.
    pub(super) fn tail_refused(&mut self, error: &WorldError) -> Action {
        let Some(tail) = self.checkpoint.tail.take() else {
            return retry(super::call_failed("events.list", error));
        };
        if error.code != WorldErrorCode::InvalidArgument {
            if tail.source == CheckpointSource::Parked {
                self.checkpoint.evict = true;
            }
            return retry(super::call_failed("events.list", error));
        }
        let cursor = self.log.base.clone().unwrap_or_default();
        match tail.source {
            CheckpointSource::Parked => self.parked_miss("cursor_rejected"),
            CheckpointSource::Storage => {
                let record = self.snapshot_log(
                    LogLevel::Warn,
                    "QuickJS runtime: snapshot cursor rejected, falling back to full replay",
                    vec![
                        ("eventsCursor", cursor.into()),
                        ("message", error.message.clone().into()),
                    ],
                );
                self.log(record);
                self.checkpoint.probed = Some((true, Some("cursor_rejected".into())));
            }
        }
        self.log = Log0::default();
        self.read_log()
    }

    /// A parked heap the delivery can't restore from: dropped, as the
    /// SDK's delivery drops it.
    fn parked_miss(&mut self, reason: &str) {
        self.checkpoint.evict = true;
        self.checkpoint.parked_miss = Some(reason.to_owned());
    }

    /// The SDK's info log of a snapshot whose tail holds an event consumed
    /// before one the snapshot holds.
    fn mark_below_cursor(&mut self, cursor: &str) {
        let record = self.snapshot_log(
            LogLevel::Info,
            "QuickJS runtime: a later write is ordered before the snapshot cursor, falling back to full replay",
            vec![("eventsCursor", cursor.to_owned().into())],
        );
        self.log(record);
    }

    /// A record of the SDK's QuickJS orchestrator about the run's
    /// snapshot, with the run.
    fn snapshot_log(
        &self,
        level: LogLevel,
        message: &str,
        attributes: Vec<(&str, JsonValue)>,
    ) -> crate::protocol::worker::LogRecord {
        crate::protocol::worker::LogRecord::new(level, message)
            .with("workflowRunId", self.message.run_id.0.clone())
            .with_all(attributes)
    }

    /// Reads whole logs and boots from the run's start for the rest of the
    /// delivery, dropping the parked heap, as the SDK's delivery does to
    /// replay a divergence again.
    pub(super) fn full_loads(&mut self) {
        if self.log.base.is_some() || self.checkpoint.restored.is_some() {
            self.checkpoint.evict = true;
        }
        self.checkpoint.off = true;
        self.checkpoint.restore = None;
        self.log = Log0::default();
    }

    /// Looks for a checkpoint again, as a new delivery does: this one starts
    /// over in place.
    pub(super) fn look_again(&mut self) {
        if self.checkpoint.off {
            return;
        }
        self.checkpoint.setup_done = false;
        self.checkpoint.looked_after_load = false;
        self.checkpoint.probed = None;
        self.checkpoint.restore = None;
        self.checkpoint.restored = None;
        self.log = Log0::default();
    }

    /// Before the workflow boots: whether to look for the run's stored
    /// snapshot first, or, when the log is a checkpoint's tail and the boot
    /// can't restore from it, to read the whole log.
    pub(super) fn before_boot(&mut self) -> Option<Action> {
        if self.checkpoint.restore.is_none() && self.log.restored > 0 {
            self.full_loads();
            return Some(self.read_run());
        }
        self.look_after_load()
    }

    /// The checkpoint the boot restores from.
    pub(super) fn take_restore(&mut self) -> Option<CheckpointSource> {
        let restore = self.checkpoint.restore.take();
        if restore.is_some() {
            self.checkpoint.restored = restore;
        }
        restore
    }

    /// Counts the events a replay hands the workflow.
    pub(super) fn note_fed(&mut self, boot: Option<Option<CheckpointSource>>, events: &[Event]) {
        let count = events.len() as u64;
        self.checkpoint.fed_since = match boot {
            Some(Some(CheckpointSource::Parked)) => {
                count
                    + self
                        .start
                        .quickjs
                        .as_ref()
                        .and_then(|settings| settings.parked.as_ref())
                        .map_or(0, |parked| parked.events_since_persisted)
            }
            Some(_) => count,
            None => self.checkpoint.fed_since + count,
        };
        if let Some(highest) = events
            .iter()
            .filter_map(|event| event.event_id.slot())
            .max()
        {
            self.checkpoint.fed_through =
                Some(self.checkpoint.fed_through.unwrap_or(0).max(highest));
        }
    }

    /// Reads the events before the restored checkpoint of the operations
    /// the workflow holds open that the log lacks, as the SDK's
    /// `hydratePreSnapshotCorrelations` reads them, before the result is
    /// taken. `Err` gives the result back when there are none to read.
    pub(super) fn hydrate(
        &mut self,
        now: Timestamp,
        result: SandboxResult,
    ) -> Result<Action, SandboxResult> {
        let operations = match &result {
            SandboxResult::Suspended { operations, .. }
            | SandboxResult::Completed { operations, .. }
            | SandboxResult::Failed { operations, .. } => operations,
            SandboxResult::Diverged { .. } | SandboxResult::Unrestored { .. } => {
                return Err(result);
            }
        };
        let lists = self
            .start
            .host
            .methods
            .iter()
            .any(|method| method == "events.listByCorrelationId");
        if self.log.restored == 0 || !lists {
            return Err(result);
        }
        let held = |id: &str| {
            id.split_once('_')
                .is_some_and(|(_, ulid)| self.log.declarations.contains_key(ulid))
        };
        // Open steps, as the SDK reads them to run them again; and waits
        // when one is due and another open one may share its timer chain.
        let mut missing: Vec<&str> = operations
            .iter()
            .filter_map(|operation| match operation {
                SandboxOperation::Step {
                    correlation_id,
                    has_created_event: true,
                    ..
                } if !held(correlation_id) => Some(correlation_id.as_str()),
                _ => None,
            })
            .collect();
        let waits: Vec<(&str, bool)> = operations
            .iter()
            .filter_map(|operation| match operation {
                SandboxOperation::Wait {
                    correlation_id,
                    resume_at,
                    has_created_event: true,
                } => Some((correlation_id.as_str(), *resume_at <= now)),
                _ => None,
            })
            .collect();
        if waits.iter().any(|(_, due)| *due) && waits.iter().any(|(_, due)| !due) {
            missing.extend(waits.iter().map(|(id, _)| *id).filter(|id| !held(id)));
        }
        let mut reading = Vec::new();
        for id in missing {
            if self.checkpoint.looked_up.insert(id.to_owned()) {
                reading.push(id.to_owned());
            }
        }
        if reading.is_empty() {
            return Err(result);
        }
        let calls = reading
            .iter()
            .map(|id| self.list_correlation(id, None))
            .collect();
        self.state = State::Hydrate(Box::new(Hydrating {
            result,
            reading,
            events: Vec::new(),
        }));
        Ok(Action::Effects(calls))
    }

    /// Takes pages of the events of open operations before the restored
    /// checkpoint: reads the next pages, or puts the events at the start
    /// of the log and takes the workflow's result.
    pub(super) fn hydrated(
        &mut self,
        now: Timestamp,
        mut hydrating: Hydrating,
        results: Vec<Result<WorldResult, WorldError>>,
    ) -> Action {
        let mut next = Vec::new();
        for (id, result) in std::mem::take(&mut hydrating.reading)
            .into_iter()
            .zip(results)
        {
            match result {
                Ok(WorldResult::Events(page)) => {
                    hydrating.events.extend(page.data);
                    if let Some(cursor) = page.cursor.filter(|_| page.has_more) {
                        next.push((id, cursor));
                    }
                }
                Ok(_) => return retry("events.listByCorrelationId returned no events"),
                Err(error) => {
                    return retry(super::call_failed("events.listByCorrelationId", &error));
                }
            }
        }
        if !next.is_empty() {
            let calls = next
                .iter()
                .map(|(id, cursor)| self.list_correlation(id, Some(cursor.clone())))
                .collect();
            hydrating.reading = next.into_iter().map(|(id, _)| id).collect();
            self.state = State::Hydrate(Box::new(hydrating));
            return Action::Effects(calls);
        }
        let below = self.log.restored;
        let events = hydrating
            .events
            .into_iter()
            .filter(|event| event.event_id.slot().is_none_or(|slot| slot <= below))
            .collect();
        self.log.hydrate(events);
        match self.on_sandbox_replayed(now, hydrating.result) {
            Ok(action) => action,
            Err(message) => retry(message),
        }
    }

    fn list_correlation(&self, id: &str, cursor: Option<String>) -> WorldCall {
        WorldCall::EventsListByCorrelationId(EventsListByCorrelationIdInput {
            run_id: self.message.run_id.clone(),
            correlation_id: id.to_owned(),
            pagination: Pagination {
                cursor,
                sort_order: Some(crate::protocol::client::SortOrder::Asc),
                ..Pagination::default()
            },
            resolve_data: crate::protocol::client::ResolveData::All,
        })
    }

    /// Takes an engine that couldn't restore the workflow from the
    /// checkpoint the replay named: reads the whole log and boots from the
    /// run's start, as the SDK's QuickJS orchestrator falls back. A snapshot
    /// stays stored, for the run's end to delete.
    pub(super) fn unrestored(&mut self, reason: String) -> Action {
        self.sandbox_fed = None;
        self.checkpoint.fallback = Some(reason);
        if self.checkpoint.restored == Some(CheckpointSource::Parked) {
            self.checkpoint.evict = true;
            self.checkpoint.offered_parked = true;
        }
        self.checkpoint.restored = None;
        self.full_loads();
        self.read_run()
    }

    /// Whether the delivery read only the log after the checkpoint it
    /// restores from.
    pub(super) fn checkpoint_tail_loaded(&self) -> bool {
        !self.checkpoint.loaded_after_load
    }

    /// Checks the events at `order` of the log, about to be handed to a
    /// workflow restored from a checkpoint, against what it consumed, as
    /// the SDK's QuickJS orchestrator checks what it feeds its VM
    /// (`checkFedOrder`): another delivery's event whose mark is below a
    /// position the workflow consumed unmarked was consumed before it, so
    /// the workflow's state is not a prefix of the run's consumption order.
    /// The reason the delivery starts over from a fresh load, which drops a
    /// checkpoint the write crossed; `None` when nothing crosses.
    pub(super) fn crosses_restored(&mut self, order: &[usize], held: bool) -> Option<String> {
        if self.log.restored == 0 {
            return None;
        }
        if !held {
            // The tail the workflow is restored with was checked as read.
            self.checkpoint.consumed_unmarked = self.log.restored;
        }
        for &index in order {
            let event = &self.log.events[index];
            let Some(slot) = event.event_id.slot() else {
                continue;
            };
            match event.consumed_through {
                None => {
                    self.checkpoint.consumed_unmarked = self.checkpoint.consumed_unmarked.max(slot);
                }
                Some(mark) if held && mark < self.checkpoint.consumed_unmarked => {
                    return Some(format!(
                        "the {} at {} is ordered before an event the VM already consumed",
                        event.kind.event_type().as_str(),
                        event.event_id.0
                    ));
                }
                Some(_) => {}
            }
        }
        None
    }

    /// Takes where the workflow stopped, for the checkpoint the delivery
    /// may capture as it ends.
    pub(super) fn note_result(&mut self, result: &SandboxResult) {
        self.checkpoint.suspended = matches!(result, SandboxResult::Suspended { .. });
    }

    /// Notes the sleeps, and the rate limit and lock calls waiting for a
    /// slot, a restored workflow waits on whose creation is before its
    /// checkpoint's cursor, as the SDK's QuickJS orchestrator times them
    /// from its VM's pending operations. Reports whether one is due, so the
    /// delivery completes or claims it before it goes on.
    pub(super) fn note_restored_waits(&mut self, now: Timestamp, result: &SandboxResult) -> bool {
        if self.log.restored == 0 {
            return false;
        }
        let SandboxResult::Suspended { operations, .. } = result else {
            return false;
        };
        let held = |id: &str| {
            self.log.events.iter().any(|event| {
                event.correlation_id == id
                    && matches!(
                        event.kind,
                        EventKind::WaitCreated(_)
                            | EventKind::RateCreated(_)
                            | EventKind::LockCreated(_)
                    )
            })
        };
        let waits: Vec<super::timers::OpenWait> = operations
            .iter()
            .filter_map(|operation| match operation {
                SandboxOperation::Wait {
                    correlation_id,
                    resume_at,
                    has_created_event: true,
                } if !held(correlation_id) => Some(super::timers::OpenWait {
                    id: correlation_id.clone(),
                    resume_at: *resume_at,
                    kind: super::timers::WaitKind::Wait,
                    slot: None,
                    creator: String::new(),
                }),
                SandboxOperation::Rate {
                    correlation_id,
                    has_created_event: true,
                    resume_at: Some(resume_at),
                    created_slot: Some(slot),
                    ..
                } if !held(correlation_id) => Some(super::timers::OpenWait {
                    id: correlation_id.clone(),
                    resume_at: *resume_at,
                    kind: super::timers::WaitKind::Rate,
                    slot: Some(*slot),
                    creator: String::new(),
                }),
                SandboxOperation::Lock {
                    correlation_id,
                    has_created_event: true,
                    retry_at,
                    created_slot: Some(slot),
                    ..
                } if !held(correlation_id) => Some(super::timers::OpenWait {
                    id: correlation_id.clone(),
                    resume_at: retry_at.unwrap_or(super::timers::UNTIMED),
                    kind: super::timers::WaitKind::Lock,
                    slot: Some(*slot),
                    creator: String::new(),
                }),
                _ => None,
            })
            .collect();
        let known: HashSet<&str> = self
            .checkpoint
            .restored_waits
            .iter()
            .map(|wait| wait.id.as_str())
            .collect();
        let new_due = waits.iter().any(|wait| {
            !known.contains(wait.id.as_str())
                && match wait.kind {
                    super::timers::WaitKind::Lock => self.lock_due(&wait.id, now),
                    _ => wait.resume_at <= now,
                }
        });
        self.checkpoint.restored_waits = waits;
        new_due && !self.due_waits(now).is_empty()
    }

    /// Before the delivery ends with `outcome`: hands the workflow the
    /// writes of the delivery's own it hasn't seen, when the delivery will
    /// capture its heap, as the SDK's QuickJS orchestrator hands its VM its
    /// own creations before it captures. `None` ends the delivery.
    pub(crate) fn feed_before_capture(
        &mut self,
        now: Timestamp,
        outcome: &crate::protocol::worker::DeliveryOutcome,
    ) -> Option<Action> {
        // A delivery that fails or loses the fence throws out of the SDK's
        // QuickJS orchestrator, which captures nothing then: an earlier
        // checkpoint of the run stays as it is.
        self.checkpoint.threw = self.refused_by_fence
            || matches!(
                outcome,
                crate::protocol::worker::DeliveryOutcome::Retry { .. }
            );
        // The outcomes the workflow took ahead of their write hold the
        // positions the World gave them.
        self.rename_taken();
        if self.checkpoint.fed_final || !self.start.optimizations.retains_workflow() {
            return None;
        }
        self.checkpoint.fed_final = true;
        self.capture_plan()?;
        if !self.holds_unfed() || self.restart {
            return None;
        }
        self.checkpoint.final_feed = Some(outcome.clone());
        Some(self.sandbox_replay(now, WorkflowVm::Quickjs))
    }

    /// Whether the log holds events the workflow on the sandboxed engine
    /// hasn't been handed.
    pub(super) fn holds_unfed(&self) -> bool {
        self.sandbox_fed
            .as_ref()
            .is_some_and(|fed| self.log.events.len() - self.log.hydrated > fed.len())
    }

    /// Takes where the workflow stopped once it was handed the delivery's
    /// own writes before the delivery ends. `None` when it wasn't, and when
    /// those writes moved it on: it made an operation the log doesn't hold,
    /// or ended, which the delivery handles as any replay's result before it
    /// ends, as the SDK's QuickJS orchestrator loops again on what its VM
    /// produces.
    pub(super) fn final_fed(&mut self, result: &SandboxResult) -> Option<Action> {
        let outcome = self.checkpoint.final_feed.take()?;
        let moved_on = match result {
            SandboxResult::Suspended { operations, .. } => operations
                .iter()
                .any(|operation| !operation.has_created_event()),
            SandboxResult::Completed { .. } | SandboxResult::Failed { .. } => true,
            SandboxResult::Diverged { .. } | SandboxResult::Unrestored { .. } => false,
        };
        if moved_on {
            return None;
        }
        self.note_result(result);
        if !matches!(result, SandboxResult::Suspended { .. }) {
            // The workflow the engine holds no longer matches the log.
            self.checkpoint.suspended = false;
            self.sandbox_fed = None;
        }
        Some(Action::Done(outcome))
    }

    /// Whether the delivery, ending now, captures the workflow's heap: to
    /// store it, and to park it.
    fn capture_plan(&mut self) -> Option<(bool, bool)> {
        let settings = self.start.quickjs.clone()?;
        self.run.as_ref()?;
        if self.engine() != Ok(WorkflowVm::Quickjs)
            || !self.checkpoint.suspended
            || self.checkpoint.threw
            || self.checkpoint.off
            || self.checkpoint.found_ended
        {
            return None;
        }
        let ended = self.log.events.iter().any(|event| {
            matches!(
                event.kind,
                EventKind::RunCompleted(_) | EventKind::RunFailed(_) | EventKind::RunCancelled(_)
            )
        });
        if ended {
            return None;
        }
        let total = self.total_events();
        let configured = self.configured_threshold();
        let threshold = self.handler_threshold();
        let persist = threshold > 0 && self.checkpoint.fed_since >= threshold;
        let park =
            configured > 0 && settings.parking && (persist || total >= settings.parking_min_events);
        // The workflow consumed every event the delivery read; its own
        // writes it may not have seen, as the SDK's log view leaves them
        // unbuffered.
        ((persist || park)
            && !self.unseen_events
            && !self.channel_busy()
            && self.unconfirmed.is_empty()
            && !settings.oversized
            && self.log.cursor.is_some())
        .then_some((persist, park))
    }

    /// Notes a run the delivery found ended: its QuickJS checkpoints are
    /// dropped and the process forgets it reached its snapshot threshold,
    /// whatever engine it records, as the SDK's delivery does for any run
    /// it finds ended.
    pub(super) fn found_ended(&mut self) {
        self.checkpoint.found_ended = true;
    }

    /// What the host does with the run's checkpoints as the delivery ends,
    /// as the SDK's QuickJS orchestrator decides as it returns: a run that
    /// ended drops its parked heap and its stored snapshot, and a suspended
    /// one is stored once it consumed its threshold of events since the
    /// last, and parked once stored or past the parking minimum, when the
    /// read cursor covers what it consumed.
    pub(crate) fn take_checkpoint(&mut self) -> Option<CheckpointDone> {
        let settings = self.start.quickjs.clone()?;
        if self.checkpoint.found_ended {
            return Some(CheckpointDone {
                evict: true,
                forget: true,
                ..Default::default()
            });
        }
        self.run.as_ref()?;
        if self.engine() != Ok(WorkflowVm::Quickjs) {
            return None;
        }
        let mut done = CheckpointDone {
            evict: self.checkpoint.evict,
            parked_miss: self.checkpoint.parked_miss.take(),
            ..Default::default()
        };
        let ended = self.log.events.iter().any(|event| {
            matches!(
                event.kind,
                EventKind::RunCompleted(_) | EventKind::RunFailed(_) | EventKind::RunCancelled(_)
            )
        });
        let policy = self.policy_threshold();
        let total = self.total_events();
        let restored_parked = self.checkpoint.restored == Some(CheckpointSource::Parked)
            || self.checkpoint.offered_parked;
        if self.handler_threshold() > 0 || restored_parked {
            done.telemetry = Some(CheckpointTelemetry {
                restored: self.checkpoint.restored,
                tail_load: self.checkpoint.restored.is_some() && self.checkpoint_tail_loaded(),
                fallback_reason: self.checkpoint.fallback.clone().or_else(|| {
                    self.checkpoint
                        .probed
                        .as_ref()
                        .and_then(|(_, reason)| reason.clone())
                }),
            });
        }
        if ended {
            done.evict = true;
            done.forget = true;
            done.delete = settings.world_snapshots
                && (self.checkpoint.stored || (policy > 0 && total >= policy));
            return Some(done);
        }
        if !self.checkpoint.suspended || self.checkpoint.off {
            return Some(done).filter(|done| done.evict || done.parked_miss.is_some());
        }
        let threshold = self.handler_threshold();
        if threshold > 0 {
            let restored = self.checkpoint.restored;
            done.below_threshold =
                Some(restored != Some(CheckpointSource::Storage) && total < threshold);
        }
        self.rename_taken();
        if let Some((persist, park)) = self.capture_plan()
            && let Some(cursor) = self.log.cursor.clone()
        {
            let fed_through_slot = self
                .sandbox_fed
                .as_ref()
                .and_then(|fed| fed.iter().filter_map(EventId::slot).max())
                .max(self.checkpoint.fed_through);
            let slot_tracked = self
                .log
                .events
                .iter()
                .all(|event| event.event_id.slot().is_some());
            done.capture = Some(CheckpointCapture {
                persist,
                park,
                events_cursor: cursor,
                event_count: self.log.through,
                slot_tracked,
                never_marked: never_marked(&self.run().execution_context),
                // The workflow's ids, with the outcomes written ahead
                // renamed to the positions the World gave them.
                fed_through_slot,
                events_since_persisted: if persist {
                    0
                } else {
                    self.checkpoint.fed_since
                },
                // As the SDK's parked heap carries its retry-exhaustion
                // scan through the events the heap consumed.
                scan: (park && self.retry_warning_threshold() > 0)
                    .then(|| self.retry_scan(fed_through_slot))
                    .and_then(|scan| scan.to_value()),
            });
            if persist {
                self.checkpoint.stored = true;
            }
        }
        Some(done)
    }
}

/// Whether a run's log can never hold a `consumedThrough` mark, as the
/// SDK's `neverAllowsSpeculativeDecisions`: it records no engine, or
/// records that it allows no speculative decisions.
fn never_marked(execution_context: &BTreeMap<String, JsonValue>) -> bool {
    if !matches!(
        execution_context.get("workflowVm"),
        Some(JsonValue::String(_))
    ) {
        return true;
    }
    matches!(
        execution_context.get(super::ahead::SPECULATIVE_DECISIONS),
        Some(JsonValue::Bool(false))
    )
}

use super::Log as Log0;

impl Log0 {
    /// Drops the first `count` events, which a checkpoint at `cursor`
    /// holds, as if the delivery had read the log after the cursor.
    fn cut(&mut self, count: u64, cursor: String) {
        let rest = self.events.split_off(count as usize);
        self.events.clear();
        self.declarations.clear();
        for event in rest {
            self.push(event);
        }
        self.restored = count;
        self.hydrated = 0;
        self.base = Some(cursor);
    }

    /// An empty log to read after a checkpoint's cursor.
    fn tail(cursor: String) -> Log0 {
        Log0 {
            base: Some(cursor),
            ..Log0::default()
        }
    }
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
