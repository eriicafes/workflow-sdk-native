//! OpenTelemetry spans and metrics, as the Workflow SDK records them.
//!
//! With the `opentelemetry` feature, the SDK records with the global
//! OpenTelemetry tracer and meter, both named `workflow`, under the Workflow
//! SDK's span and attribute names, so traces of every language read alike:
//!
//! - `workflow.start <workflow>` for each start of a run;
//! - `workflow.execute <workflow>`, a consumer span, for each delivery,
//!   with the queue message's `messaging.*` attributes;
//! - `workflow.run <workflow>` for each workflow a delivery holds, from the
//!   replay that starts it until it returns, fails or is discarded;
//! - `step.execute <step>` for each step attempt, with a `step.execute`
//!   span of the step's own code, and the histogram
//!   `workflow.step.execute.duration` in milliseconds;
//! - `world.<namespace>.<method>` for each World call a delivery makes, and
//!   `queue.publish`, a producer span, for each message it queues;
//! - `hook.resume` for each hook resume;
//! - client spans of stream reads and writes: `workflow.stream.flush` for
//!   each store of a writer's buffered chunks, `workflow.stream.close` for
//!   each close of a stream, `workflow.stream.read` from a reader's first
//!   read to its first chunk, `workflow.stream.read.resolve_key` for each
//!   lookup of the run's key, and `workflow.stream.read.complete` once a
//!   reader reaches the end.
//!
//! `WORKFLOW_TRACE_MODE` sets how a delivery's span relates to the trace
//! its run was started in: `linked`, the default, makes each delivery its
//! own trace, linked to the run's origin; `continuous` makes the origin the
//! parent of every delivery's span, so the run is one trace. The messages a
//! delivery queues carry the trace context it was sent in, as the Workflow
//! SDK's do: the run's origin in linked mode, and the delivery's span in
//! continuous mode.
//!
//! Without the feature, every function here records nothing.

use std::collections::BTreeMap;

/// Returns the short name spans give a workflow or step: the function after
/// the last `//` and `/`, so `workflow//app/flows//order` displays as
/// `order`.
#[cfg(any(feature = "opentelemetry", test))]
pub(crate) fn display_name(name: &str) -> &str {
    let name = name.rsplit_once("//").map_or(name, |(_, after)| after);
    name.rsplit_once('/').map_or(name, |(_, after)| after)
}

/// The trace context of the calling code, as OpenTelemetry's global
/// propagator writes it, and empty outside a trace or without the
/// `opentelemetry` feature.
pub(crate) fn current_carrier() -> BTreeMap<String, String> {
    #[cfg(feature = "opentelemetry")]
    {
        imp::inject(&opentelemetry::Context::current())
    }
    #[cfg(not(feature = "opentelemetry"))]
    BTreeMap::new()
}

pub(crate) use imp::{
    CallSpan, DeliveryTrace, RunSpan, StepSpan, hook_resume, step_code, stream_span, workflow_start,
};

/// The value of a stream span's attribute.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(not(feature = "opentelemetry"), allow(dead_code))]
pub(crate) enum SpanValue {
    Int(i64),
    Bool(bool),
    Text(&'static str),
}

#[cfg(feature = "opentelemetry")]
mod imp {
    use std::borrow::Cow;
    use std::collections::{BTreeMap, HashMap};
    use std::future::Future;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    use opentelemetry::baggage::BaggageExt;
    use opentelemetry::context::FutureExt;
    use opentelemetry::trace::{Link, SpanContext, SpanKind, Status, TraceContextExt, Tracer};
    use opentelemetry::{Array, Context, KeyValue, StringValue, Value, global};
    use workflow_sdk_rs_core::protocol::entities::{Hook, Run};
    use workflow_sdk_rs_core::protocol::event::JsonValue;
    use workflow_sdk_rs_core::protocol::ids::RunId;
    use workflow_sdk_rs_core::protocol::queue::{
        QueueMeta, QueuePayload, WorkflowInvokePayload, queue_workflow_name,
    };
    use workflow_sdk_rs_core::protocol::store::StoreCommit;
    use workflow_sdk_rs_core::protocol::worker::{
        DeliveryOutcome, LingerTimes, ReplayResult, RunInfo, StepInvocation, StepOutcome,
    };
    use workflow_sdk_rs_core::protocol::world::{WorldCall, WorldError, WorldResult};

    use super::display_name;
    use crate::Error;

    /// The name the SDK's tracer and meter record with.
    const INSTRUMENTATION: &str = "workflow";

    fn tracer() -> global::BoxedTracer {
        global::tracer(INSTRUMENTATION)
    }

    /// An error message OpenTelemetry records as an exception.
    #[derive(Debug)]
    struct Recorded(String);

    impl std::fmt::Display for Recorded {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }

    impl std::error::Error for Recorded {}

    /// Records `message` as the error of the span in `cx`.
    fn fail(cx: &Context, message: &str) {
        let span = cx.span();
        span.record_error(&Recorded(message.to_owned()));
        span.set_status(Status::error(message.to_owned()));
    }

    /// The trace context of `cx`, as the global propagator writes it.
    pub(super) fn inject(cx: &Context) -> BTreeMap<String, String> {
        let mut carrier = HashMap::new();
        global::get_text_map_propagator(|propagator| propagator.inject_context(cx, &mut carrier));
        carrier.into_iter().collect()
    }

    /// The span context `carrier` holds, read with the global propagator,
    /// when it holds a valid one.
    fn extract(carrier: &BTreeMap<String, String>) -> Option<Context> {
        if carrier.is_empty() {
            return None;
        }
        let carrier: HashMap<String, String> = carrier.clone().into_iter().collect();
        let cx = global::get_text_map_propagator(|propagator| propagator.extract(&carrier));
        cx.span().span_context().is_valid().then_some(cx)
    }

    fn span_context(cx: &Context) -> SpanContext {
        cx.span().span_context().clone()
    }

    /// The trace carrier a run's execution context records.
    fn execution_carrier(context: &BTreeMap<String, JsonValue>) -> BTreeMap<String, String> {
        match context.get("traceCarrier") {
            Some(JsonValue::Object(carrier)) => carrier
                .iter()
                .filter_map(|(key, value)| match value {
                    JsonValue::String(value) => Some((key.clone(), value.clone())),
                    _ => None,
                })
                .collect(),
            _ => BTreeMap::new(),
        }
    }

    /// How a delivery's span relates to the trace its run was started in.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mode {
        Linked,
        Continuous,
    }

    impl Mode {
        fn from_env() -> Self {
            static WARNED: AtomicBool = AtomicBool::new(false);
            match std::env::var("WORKFLOW_TRACE_MODE").as_deref() {
                Ok("continuous") => Mode::Continuous,
                Ok("linked") | Ok("") | Err(_) => Mode::Linked,
                Ok(other) => {
                    if !WARNED.swap(true, Ordering::Relaxed) {
                        tracing::warn!(
                            value = other,
                            "Unrecognized WORKFLOW_TRACE_MODE value; expected \"linked\" or \"continuous\". Falling back to \"linked\"."
                        );
                    }
                    Mode::Linked
                }
            }
        }

        fn as_str(self) -> &'static str {
            match self {
                Mode::Linked => "linked",
                Mode::Continuous => "continuous",
            }
        }
    }

    /// The `workflow.execute` span of a delivery, and what the delivery's
    /// other spans and messages take from it.
    pub(crate) struct DeliveryTrace {
        cx: Context,
        mode: Mode,
        /// The run's origin, which the messages the delivery queues carry
        /// in linked mode.
        origin: Mutex<BTreeMap<String, String>>,
        /// The delivery's run was recorded on the span.
        traced: AtomicBool,
        /// The span is linked to, or a child of, the run's origin.
        linked: AtomicBool,
        /// The span names its workflow.
        named: bool,
    }

    impl DeliveryTrace {
        /// Starts the span of the delivery of `message`.
        pub(crate) fn start(message: &QueuePayload, meta: &QueueMeta) -> Self {
            let mode = Mode::from_env();
            let empty = WorkflowInvokePayload::default();
            let invoke = message.invoke().unwrap_or(&empty);
            let mut name = queue_workflow_name(&meta.queue_name)
                .unwrap_or_default()
                .to_owned();
            if name.is_empty()
                && let Some(input) = &invoke.run_input
            {
                name = input.workflow_name.clone();
            }
            let mut origin = invoke.trace_carrier.clone().unwrap_or_default();
            if origin.is_empty()
                && let Some(input) = &invoke.run_input
            {
                origin = execution_carrier(&input.execution_context);
            }
            let origin_cx = extract(&origin);
            let current = Context::current();
            let mut parent = current.clone();
            let mut links = Vec::new();
            let linked = origin_cx.is_some();
            match (&origin_cx, mode) {
                (Some(origin), Mode::Linked) => {
                    links.push(Link::with_context(span_context(origin)));
                }
                (origin, Mode::Continuous) => {
                    if current.span().span_context().is_valid() {
                        links.push(Link::with_context(span_context(&current)));
                    }
                    if let Some(origin) = origin {
                        parent = origin.clone();
                    }
                }
                (None, Mode::Linked) => {}
            }
            let mut attributes = vec![
                KeyValue::new("workflow.operation", "execute_v2"),
                KeyValue::new("messaging.operation.type", "process"),
                KeyValue::new("workflow.run.id", invoke.run_id.0.clone()),
                KeyValue::new("workflow.trace.mode", mode.as_str()),
                KeyValue::new("workflow.delivery.attempt", i64::from(meta.attempt)),
            ];
            if !name.is_empty() {
                attributes.push(KeyValue::new("workflow.name", name.clone()));
            }
            if !meta.queue_name.is_empty() {
                attributes.push(KeyValue::new(
                    "messaging.destination.name",
                    meta.queue_name.clone(),
                ));
            }
            if !meta.message_id.is_empty() {
                attributes.push(KeyValue::new(
                    "messaging.message.id",
                    meta.message_id.clone(),
                ));
            }
            if meta.delivery_count > 0 {
                attributes.push(KeyValue::new(
                    "workflow.delivery.count",
                    i64::from(meta.delivery_count),
                ));
            }
            if let Some(created) = meta.created_at {
                let overhead = crate::runtime::now().0.saturating_sub(created.0).max(0);
                attributes.push(KeyValue::new("workflow.queue.overhead_ms", overhead));
            }
            // The delivery's run and workflow travel as baggage, as the
            // Workflow SDK sets them.
            let mut baggage = vec![KeyValue::new("workflow.run_id", invoke.run_id.0.clone())];
            if !name.is_empty() {
                baggage.push(KeyValue::new("workflow.name", name.clone()));
            }
            let parent = parent.with_baggage(baggage);
            let span_name = if name.is_empty() {
                "workflow.execute".to_owned()
            } else {
                format!("workflow.execute {}", display_name(&name))
            };
            let tracer = tracer();
            let span = tracer
                .span_builder(span_name)
                .with_kind(SpanKind::Consumer)
                .with_attributes(attributes)
                .with_links(links)
                .start_with_context(&tracer, &parent);
            DeliveryTrace {
                cx: parent.with_span(span),
                mode,
                origin: Mutex::new(if linked { origin } else { BTreeMap::new() }),
                traced: AtomicBool::new(false),
                linked: AtomicBool::new(linked),
                named: !name.is_empty(),
            }
        }

        /// Runs the delivery in its span's context.
        pub(crate) fn instrument<F: Future>(&self, delivery: F) -> impl Future<Output = F::Output> {
            delivery.with_context(self.cx.clone())
        }

        /// Records the delivery's run on its span once, the first time a
        /// World call reads it, and in linked mode links the span to the
        /// trace the run was started in when the message carried none.
        fn trace_run(&self, run: &Run) {
            if self.traced.swap(true, Ordering::Relaxed) {
                return;
            }
            let span = self.cx.span();
            if !self.named {
                span.set_attribute(KeyValue::new("workflow.name", run.workflow_name.clone()));
            }
            span.set_attribute(KeyValue::new(
                "workflow.run.spec_version",
                i64::from(run.spec_version),
            ));
            if self.mode != Mode::Linked {
                return;
            }
            let mut origin = lock(&self.origin);
            if !origin.is_empty() {
                return;
            }
            let carrier = execution_carrier(&run.execution_context);
            if let Some(cx) = extract(&carrier) {
                span.add_link(span_context(&cx), Vec::new());
                self.linked.store(true, Ordering::Relaxed);
                *origin = carrier;
            }
        }

        /// Gives each run message `call` queues the trace context it is
        /// sent in, unless it carries one: the run's origin in linked mode,
        /// when the delivery knows it, and otherwise the delivery's span.
        pub(crate) fn prepare(&self, call: &mut WorldCall) {
            let messages: Vec<&mut QueuePayload> = match call {
                WorldCall::Queue(input) => vec![&mut input.message],
                WorldCall::QueueBatch(input) => input
                    .items
                    .iter_mut()
                    .map(|item| &mut item.message)
                    .collect(),
                _ => return,
            };
            let mut carrier = None;
            for message in messages {
                let QueuePayload::Invoke(invoke) = message else {
                    continue;
                };
                if invoke.trace_carrier.is_some() {
                    continue;
                }
                let carrier = carrier.get_or_insert_with(|| {
                    let origin = lock(&self.origin);
                    if self.mode == Mode::Linked && !origin.is_empty() {
                        origin.clone()
                    } else {
                        inject(&self.cx)
                    }
                });
                if !carrier.is_empty() {
                    invoke.trace_carrier = Some(carrier.clone());
                }
            }
        }

        /// Starts the span of a World call the delivery makes.
        pub(crate) fn call(&self, call: &WorldCall) -> CallSpan {
            self.described(describe(call))
        }

        /// Starts the span of a commit on the World's Store, which is that
        /// of the call that writes its events. `None` for one without any.
        pub(crate) fn commit(&self, commit: &StoreCommit) -> Option<CallSpan> {
            let first = commit.events.first()?;
            let mut attributes = vec![KeyValue::new("workflow.run.id", first.run_id.0.clone())];
            let name = if commit.events.len() == 1 {
                format!("world.events.create {}", first.kind.event_type().as_str())
            } else {
                let count = commit.events.len() as i64;
                attributes.push(KeyValue::new("workflow.events.count", count));
                "world.events.createBatch".to_owned()
            };
            Some(self.described((name, SpanKind::Internal, attributes)))
        }

        fn described(&self, described: (String, SpanKind, Vec<KeyValue>)) -> CallSpan {
            let (name, kind, mut attributes) = described;
            attributes.push(KeyValue::new("rpc.method", name.clone()));
            let tracer = tracer();
            let span = tracer
                .span_builder(name)
                .with_kind(kind)
                .with_attributes(attributes)
                .start_with_context(&tracer, &self.cx);
            CallSpan {
                cx: self.cx.with_span(span),
            }
        }

        /// Records what a World call returned that the delivery's span
        /// reads: the delivery's run.
        pub(crate) fn observe(&self, result: &WorldResult) {
            if self.traced.load(Ordering::Relaxed) {
                return;
            }
            match result {
                WorldResult::Run(run) => self.trace_run(run),
                WorldResult::Event(result) => {
                    if let Some(run) = &result.run {
                        self.trace_run(run);
                    }
                }
                _ => {}
            }
        }

        /// Starts the `workflow.run` span of a workflow the delivery holds.
        pub(crate) fn workflow_run(&self, run: &RunInfo) -> RunSpan {
            let tracer = tracer();
            let span = tracer
                .span_builder(format!("workflow.run {}", run.workflow_name))
                .with_attributes(vec![
                    KeyValue::new("workflow.name", run.workflow_name.clone()),
                    KeyValue::new("workflow.run.id", run.run_id.0.clone()),
                    KeyValue::new("workflow.execution.mode", "replay"),
                ])
                .start_with_context(&tracer, &self.cx);
            RunSpan {
                cx: self.cx.with_span(span),
                jobs: 0,
            }
        }

        /// Starts the `step.execute` span of a step attempt.
        pub(crate) fn step(&self, invocation: &StepInvocation) -> StepSpan {
            let tracer = tracer();
            let mut attributes = vec![
                KeyValue::new("step.name", invocation.step_name.clone()),
                KeyValue::new("workflow.name", invocation.run.workflow_name.clone()),
                KeyValue::new("workflow.run.id", invocation.run.run_id.0.clone()),
                KeyValue::new("step.id", invocation.step_id.0.clone()),
                KeyValue::new("step.attempt", i64::from(invocation.attempt)),
                KeyValue::new(
                    "step.max_retries",
                    i64::from(invocation.max_attempts.saturating_sub(1)),
                ),
                KeyValue::new("step.inline", invocation.inline),
            ];
            // The step latency the core measured, as the SDK sets it before
            // the step's code runs.
            if let Some(latency) = &invocation.latency {
                let millis = [
                    ("step.ttfs_ms", latency.ttfs),
                    ("step.stso_ms", latency.stso),
                    ("step.rsfs_ms", latency.rsfs),
                    (
                        "step.final_scheduling_replay_ms",
                        latency.final_scheduling_replay,
                    ),
                ];
                for (name, value) in millis {
                    if let Some(value) = value {
                        attributes.push(KeyValue::new(
                            name,
                            i64::try_from(value).unwrap_or(i64::MAX),
                        ));
                    }
                }
                let optimizations: Vec<StringValue> = latency
                    .optimizations
                    .iter()
                    .flatten()
                    .map(|name| name.clone().into())
                    .collect();
                attributes.push(KeyValue::new(
                    "step.latency_optimizations",
                    Value::Array(Array::String(optimizations)),
                ));
            }
            let span = tracer
                .span_builder(format!(
                    "step.execute {}",
                    display_name(&invocation.step_name)
                ))
                .with_attributes(attributes)
                .start_with_context(&tracer, &self.cx);
            StepSpan {
                cx: self.cx.with_span(span),
                attempt: invocation.attempt,
                max_attempts: invocation.max_attempts,
            }
        }

        /// Records how long the delivery lingered with nothing left to run,
        /// by what for, as the SDK's `workflow.linger.*_ms` attributes.
        pub(crate) fn lingered(&self, times: &LingerTimes) {
            let span = self.cx.span();
            span.set_attribute(KeyValue::new("workflow.linger.wait_ms", times.wait as i64));
            span.set_attribute(KeyValue::new("workflow.linger.step_ms", times.step as i64));
            span.set_attribute(KeyValue::new("workflow.linger.hook_ms", times.hook as i64));
        }

        /// Records whether an orchestrator delivery took the turbo path,
        /// and the age of a first message too old for it.
        pub(crate) fn turbo(&self, turbo: bool, skipped_message_age_ms: Option<u64>) {
            let span = self.cx.span();
            span.set_attribute(KeyValue::new("workflow.turbo", turbo));
            if let Some(age) = skipped_message_age_ms {
                span.set_attribute(KeyValue::new(
                    "workflow.turbo_skipped_message_age_ms",
                    age as i64,
                ));
            }
        }

        /// Sets the attributes the core reports for the delivery.
        pub(crate) fn attributes(&self, attributes: &BTreeMap<String, JsonValue>) {
            set_attributes(&self.cx, attributes);
        }

        /// Records why an orchestrator delivery ended early or restarted
        /// in place, and whether it handed its run to the next delivery,
        /// as the SDK's `workflow.delivery.exit_reason` and
        /// `workflow.delivery.handoff`, when either is known. The span has
        /// the reason up to its first colon, so its values are bounded.
        pub(crate) fn exit(&self, reason: Option<&str>, handoff: bool) {
            if reason.is_none() && !handoff {
                return;
            }
            let span = self.cx.span();
            if let Some(reason) = reason {
                span.set_attribute(KeyValue::new(
                    "workflow.delivery.exit_reason",
                    reason.split(':').next().unwrap_or(reason).to_owned(),
                ));
            }
            span.set_attribute(KeyValue::new("workflow.delivery.handoff", handoff));
        }

        /// Ends the delivery's span with how the delivery ended.
        pub(crate) fn end(&self, outcome: &DeliveryOutcome) {
            let span = self.cx.span();
            span.set_attribute(KeyValue::new(
                "workflow.trace.propagated",
                self.linked.load(Ordering::Relaxed),
            ));
            match outcome {
                DeliveryOutcome::Ack => {}
                DeliveryOutcome::Redeliver { after } => {
                    span.set_attribute(KeyValue::new(
                        "workflow.delivery.redeliver_after_ms",
                        after.0 as i64,
                    ));
                }
                DeliveryOutcome::Retry { message, .. } => fail(&self.cx, message),
            }
            span.end();
        }
    }

    /// Sets attributes the core reports on the span of `cx`.
    fn set_attributes(cx: &Context, attributes: &BTreeMap<String, JsonValue>) {
        let span = cx.span();
        for (name, value) in attributes {
            let value = match value {
                JsonValue::Integer(value) => Value::I64(*value),
                JsonValue::Float(value) => Value::F64(*value),
                JsonValue::String(value) => Value::String(value.clone().into()),
                JsonValue::Bool(value) => Value::Bool(*value),
                _ => continue,
            };
            span.set_attribute(KeyValue::new(name.clone(), value));
        }
    }

    /// The span name, kind and attributes of a World call.
    fn describe(call: &WorldCall) -> (String, SpanKind, Vec<KeyValue>) {
        let run = |id: &RunId| vec![KeyValue::new("workflow.run.id", id.0.clone())];
        let internal = |name: &str, attributes| (name.to_owned(), SpanKind::Internal, attributes);
        match call {
            WorldCall::RunsGet(input) => internal("world.runs.get", run(&input.run_id)),
            WorldCall::RunsGetEncryptionKey(input) => {
                internal("world.runs.getEncryptionKey", run(&input.run_id))
            }
            WorldCall::EventsCreate(input) => (
                format!(
                    "world.events.create {}",
                    input.event.kind.event_type().as_str()
                ),
                SpanKind::Internal,
                run(&input.run_id),
            ),
            WorldCall::EventsCreateBatch(input) => {
                let mut attributes = run(&input.run_id);
                attributes.push(KeyValue::new(
                    "workflow.events.count",
                    input.events.len() as i64,
                ));
                internal("world.events.createBatch", attributes)
            }
            WorldCall::EventsGet(input) => internal("world.events.get", run(&input.run_id)),
            WorldCall::EventsList(input) => internal("world.events.list", run(&input.run_id)),
            WorldCall::EventsListByCorrelationId(input) => {
                internal("world.events.listByCorrelationId", run(&input.run_id))
            }
            WorldCall::StreamsWriteMulti(input) => {
                let mut attributes = run(&input.run_id);
                attributes.push(KeyValue::new("workflow.stream.name", input.name.clone()));
                internal("world.streams.writeMulti", attributes)
            }
            WorldCall::StreamsClose(input) => {
                let mut attributes = run(&input.run_id);
                attributes.push(KeyValue::new("workflow.stream.name", input.name.clone()));
                internal("world.streams.close", attributes)
            }
            WorldCall::HooksGetByToken(_) => internal("world.hooks.getByToken", Vec::new()),
            WorldCall::LocksTick(input) => internal(
                "world.locks.tick",
                vec![KeyValue::new("workflow.lock.tick.id", input.id.clone())],
            ),
            WorldCall::Queue(input) => (
                "queue.publish".to_owned(),
                SpanKind::Producer,
                publish(&input.queue_name, None),
            ),
            WorldCall::QueueBatch(input) => (
                "queue.publish".to_owned(),
                SpanKind::Producer,
                publish(&input.queue_name, Some(input.items.len())),
            ),
        }
    }

    fn publish(queue_name: &str, batch: Option<usize>) -> Vec<KeyValue> {
        let mut attributes = vec![KeyValue::new("messaging.operation.type", "publish")];
        if !queue_name.is_empty() {
            attributes.push(KeyValue::new(
                "messaging.destination.name",
                queue_name.to_owned(),
            ));
        }
        if let Some(count) = batch {
            attributes.push(KeyValue::new("messaging.batch.message_count", count as i64));
        }
        attributes
    }

    /// The span of a World call.
    pub(crate) struct CallSpan {
        cx: Context,
    }

    impl CallSpan {
        /// Runs the call in the span's context.
        pub(crate) fn instrument<F: Future>(&self, call: F) -> impl Future<Output = F::Output> {
            call.with_context(self.cx.clone())
        }

        /// Ends the span with the call's result.
        pub(crate) fn end(self, result: &Result<WorldResult, WorldError>) {
            match result {
                Ok(WorldResult::Queued(queued)) if !queued.message_id.is_empty() => {
                    self.cx.span().set_attribute(KeyValue::new(
                        "messaging.message.id",
                        queued.message_id.clone(),
                    ));
                }
                Ok(_) => {}
                Err(error) => fail(&self.cx, &error.message),
            }
            self.cx.span().end();
        }
    }

    /// The `workflow.run` span of a workflow a delivery holds.
    pub(crate) struct RunSpan {
        cx: Context,
        jobs: usize,
    }

    impl RunSpan {
        /// Counts the jobs of a replay of the workflow.
        pub(crate) fn replayed(&mut self, jobs: usize) {
            self.jobs += jobs;
        }

        /// Ends the span: with the workflow's result when it returned or
        /// failed, and as suspended when the delivery discards the
        /// workflow while it waits. `events` is the number of the run's
        /// events the delivery read.
        pub(crate) fn end(self, result: Option<&ReplayResult>, events: usize) {
            let span = self.cx.span();
            span.set_attribute(KeyValue::new("workflow.jobs.count", self.jobs as i64));
            span.set_attribute(KeyValue::new("workflow.events.count", events as i64));
            match result {
                Some(ReplayResult::Completed { .. }) => {
                    span.set_attribute(KeyValue::new("workflow.run.status", "completed"));
                }
                Some(ReplayResult::Failed { error, .. }) => {
                    span.set_attribute(KeyValue::new("workflow.run.status", "failed"));
                    let error = Error::from_devalue(&crate::executor::text(error));
                    span.set_attribute(KeyValue::new(
                        "workflow.error.name",
                        error.name().to_owned(),
                    ));
                    fail(&self.cx, error.message());
                }
                Some(ReplayResult::Stopped) => {
                    span.set_attribute(KeyValue::new("workflow.run.status", "running"));
                    span.set_attribute(KeyValue::new("workflow.suspension.state", "stopped"));
                }
                Some(ReplayResult::Suspended { .. }) | None => {
                    span.set_attribute(KeyValue::new("workflow.run.status", "running"));
                    span.set_attribute(KeyValue::new("workflow.suspension.state", "suspended"));
                }
            }
            span.end();
        }
    }

    /// The `step.execute` span of a step attempt.
    pub(crate) struct StepSpan {
        cx: Context,
        attempt: u32,
        max_attempts: u32,
    }

    impl StepSpan {
        /// Runs the attempt in the span's context.
        pub(crate) fn instrument<F: Future>(&self, attempt: F) -> impl Future<Output = F::Output> {
            attempt.with_context(self.cx.clone())
        }

        /// Sets the attributes the core reports for the attempt once it
        /// returned: the time to resume of the hook resume it reports, as
        /// the SDK's step executor sets it.
        pub(crate) fn set_attributes(&self, attributes: &BTreeMap<String, JsonValue>) {
            set_attributes(&self.cx, attributes);
        }

        /// Ends the span with how the attempt ended, as the Workflow SDK
        /// records it: completed, or the error and either the retry or the
        /// step's failure.
        pub(crate) fn end(self, outcome: &StepOutcome) {
            let span = self.cx.span();
            match outcome {
                StepOutcome::NotRun { .. } => {}
                StepOutcome::Completed { .. } => {
                    span.set_attribute(KeyValue::new("step.status", "completed"));
                }
                StepOutcome::Failed {
                    error,
                    message,
                    fatal,
                    retry_after_ms,
                    aborted,
                } => {
                    let fatal = &(*fatal || *aborted);
                    let error = Error::from_devalue(&crate::executor::text(error));
                    let name = error.name().to_owned();
                    let category = if *fatal {
                        "fatal"
                    } else if retry_after_ms.is_some() {
                        "retryable"
                    } else {
                        "transient"
                    };
                    span.set_attributes([
                        KeyValue::new("step.error.name", name.clone()),
                        KeyValue::new("step.error.message", message.clone()),
                        KeyValue::new("error.type", name),
                        KeyValue::new("error.category", category),
                        KeyValue::new("error.retryable", !*fatal),
                    ]);
                    fail(&self.cx, message);
                    if *fatal {
                        span.set_attributes([
                            KeyValue::new("step.status", "failed"),
                            KeyValue::new("step.fatal_error", true),
                        ]);
                    } else if self.attempt >= self.max_attempts {
                        span.set_attributes([
                            KeyValue::new("step.status", "failed"),
                            KeyValue::new("step.retry.exhausted", true),
                        ]);
                    } else {
                        let seconds = retry_after_ms
                            .map_or(1, |after| (after.0.div_ceil(1000) as i64).max(1));
                        span.set_attributes([
                            KeyValue::new("step.retry.timeout_seconds", seconds),
                            KeyValue::new("step.retry.will_retry", true),
                        ]);
                    }
                }
            }
            span.end();
        }
    }

    /// Runs a step's own code in a `step.execute` span, and records how
    /// long it ran in the `workflow.step.execute.duration` histogram, with
    /// `workflow.step.status` `error` when `failed` reports its output a
    /// failure and `ok` otherwise.
    pub(crate) async fn step_code<F: Future>(
        code: F,
        failed: impl FnOnce(&F::Output) -> Option<String>,
    ) -> F::Output {
        let parent = Context::current();
        let tracer = tracer();
        let span = tracer
            .span_builder("step.execute")
            .start_with_context(&tracer, &parent);
        let cx = parent.with_span(span);
        let started = Instant::now();
        let output = code.with_context(cx.clone()).await;
        let elapsed = started.elapsed().as_secs_f64() * 1000.0;
        let failure = failed(&output);
        if let Some(message) = &failure {
            fail(&cx, message);
        }
        cx.span().end();
        let histogram = global::meter(INSTRUMENTATION)
            .f64_histogram("workflow.step.execute.duration")
            .with_description("Duration of user step execution")
            .with_unit("ms")
            .build();
        let status = if failure.is_some() { "error" } else { "ok" };
        histogram.record(elapsed, &[KeyValue::new("workflow.step.status", status)]);
        output
    }

    /// Runs a start of a run of the workflow `name` in its `workflow.start`
    /// span, so the run records the span as the trace it was started in.
    pub(crate) async fn workflow_start<F>(name: &str, start: F) -> Result<RunId, Error>
    where
        F: Future<Output = Result<RunId, Error>>,
    {
        let parent = Context::current();
        let tracer = tracer();
        let span = tracer
            .span_builder(format!("workflow.start {}", display_name(name)))
            .with_attributes(vec![
                KeyValue::new("workflow.name", name.to_owned()),
                KeyValue::new("workflow.operation", "start"),
            ])
            .start_with_context(&tracer, &parent);
        let cx = parent.with_span(span);
        let result = start.with_context(cx.clone()).await;
        match &result {
            Ok(run_id) => cx
                .span()
                .set_attribute(KeyValue::new("workflow.run.id", run_id.0.clone())),
            Err(error) => fail(&cx, &error.to_string()),
        }
        cx.span().end();
        result
    }

    /// Runs a resume of the hook that holds `token` in its `hook.resume`
    /// span, which records the hook it reached.
    pub(crate) async fn hook_resume<F>(token: &str, resume: F) -> Result<Hook, WorldError>
    where
        F: Future<Output = Result<Hook, WorldError>>,
    {
        let parent = Context::current();
        let tracer = tracer();
        let span = tracer
            .span_builder("hook.resume")
            .with_attributes(vec![KeyValue::new(
                "workflow.hook.token",
                Cow::Owned::<str>(token.to_owned()),
            )])
            .start_with_context(&tracer, &parent);
        let cx = parent.with_span(span);
        let result = resume.with_context(cx.clone()).await;
        let span = cx.span();
        match &result {
            Ok(hook) => span.set_attributes([
                KeyValue::new("workflow.hook.found", true),
                KeyValue::new("workflow.hook.id", hook.hook_id.0.clone()),
                KeyValue::new("workflow.run.id", hook.run_id.0.clone()),
                KeyValue::new("workflow.name", hook.resume_context.workflow_name.clone()),
            ]),
            Err(error) => {
                if error.name.as_deref() == Some("HookNotFoundError") {
                    span.set_attribute(KeyValue::new("workflow.hook.found", false));
                }
                fail(&cx, &error.message);
            }
        }
        span.end();
        result
    }

    /// Records the client span `name` of the stream `stream` of the run
    /// `run_id`, from `started` until now, with `attributes`, as the
    /// Workflow SDK's `recordElapsedSpan` records its stream spans.
    pub(crate) fn stream_span(
        name: &'static str,
        started: std::time::SystemTime,
        run_id: &str,
        stream: &str,
        attributes: &[(&'static str, super::SpanValue)],
    ) {
        use super::SpanValue;
        let mut values: Vec<KeyValue> = attributes
            .iter()
            .map(|(key, value)| match *value {
                SpanValue::Int(value) => KeyValue::new(*key, value),
                SpanValue::Bool(value) => KeyValue::new(*key, value),
                SpanValue::Text(value) => KeyValue::new(*key, value),
            })
            .collect();
        values.push(KeyValue::new("workflow.run.id", run_id.to_owned()));
        values.push(KeyValue::new("workflow.stream.name", stream.to_owned()));
        let tracer = tracer();
        let mut span = tracer
            .span_builder(name)
            .with_kind(SpanKind::Client)
            .with_start_time(started)
            .with_attributes(values)
            .start_with_context(&tracer, &Context::current());
        opentelemetry::trace::Span::end(&mut span);
    }

    fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(not(feature = "opentelemetry"))]
mod imp {
    use std::future::Future;

    use workflow_sdk_rs_core::protocol::entities::Hook;
    use workflow_sdk_rs_core::protocol::ids::RunId;
    use workflow_sdk_rs_core::protocol::queue::{QueueMeta, QueuePayload};
    use workflow_sdk_rs_core::protocol::store::StoreCommit;
    use workflow_sdk_rs_core::protocol::worker::{
        DeliveryOutcome, LingerTimes, ReplayResult, RunInfo, StepInvocation, StepOutcome,
    };
    use workflow_sdk_rs_core::protocol::world::{WorldCall, WorldError, WorldResult};

    use crate::Error;

    /// A delivery's trace, which records nothing.
    pub(crate) struct DeliveryTrace;

    impl DeliveryTrace {
        pub(crate) fn start(_: &QueuePayload, _: &QueueMeta) -> Self {
            DeliveryTrace
        }

        pub(crate) fn instrument<F: Future>(&self, delivery: F) -> F {
            delivery
        }

        pub(crate) fn prepare(&self, _: &mut WorldCall) {}

        pub(crate) fn commit(&self, _: &StoreCommit) -> Option<CallSpan> {
            None
        }

        pub(crate) fn call(&self, _: &WorldCall) -> CallSpan {
            CallSpan
        }

        pub(crate) fn observe(&self, _: &WorldResult) {}

        pub(crate) fn workflow_run(&self, _: &RunInfo) -> RunSpan {
            RunSpan
        }

        pub(crate) fn step(&self, _: &StepInvocation) -> StepSpan {
            StepSpan
        }

        pub(crate) fn lingered(&self, _: &LingerTimes) {}

        pub(crate) fn turbo(&self, _: bool, _: Option<u64>) {}

        pub(crate) fn exit(&self, _: Option<&str>, _: bool) {}

        pub(crate) fn attributes(
            &self,
            _: &std::collections::BTreeMap<String, workflow_sdk_rs_core::protocol::value::Value>,
        ) {
        }

        pub(crate) fn end(&self, _: &DeliveryOutcome) {}
    }

    /// A World call's span, which records nothing.
    pub(crate) struct CallSpan;

    impl CallSpan {
        pub(crate) fn instrument<F: Future>(&self, call: F) -> F {
            call
        }

        pub(crate) fn end(self, _: &Result<WorldResult, WorldError>) {}
    }

    /// A workflow's span, which records nothing.
    pub(crate) struct RunSpan;

    impl RunSpan {
        pub(crate) fn replayed(&mut self, _: usize) {}

        pub(crate) fn end(self, _: Option<&ReplayResult>, _: usize) {}
    }

    /// A step attempt's span, which records nothing.
    pub(crate) struct StepSpan;

    impl StepSpan {
        pub(crate) fn instrument<F: Future>(&self, attempt: F) -> F {
            attempt
        }

        pub(crate) fn set_attributes(
            &self,
            _: &std::collections::BTreeMap<String, workflow_sdk_rs_core::protocol::value::Value>,
        ) {
        }

        pub(crate) fn end(self, _: &StepOutcome) {}
    }

    pub(crate) async fn step_code<F: Future>(
        code: F,
        _: impl FnOnce(&F::Output) -> Option<String>,
    ) -> F::Output {
        code.await
    }

    pub(crate) async fn workflow_start<F>(_: &str, start: F) -> Result<RunId, Error>
    where
        F: Future<Output = Result<RunId, Error>>,
    {
        start.await
    }

    pub(crate) fn stream_span(
        _: &'static str,
        _: std::time::SystemTime,
        _: &str,
        _: &str,
        _: &[(&'static str, super::SpanValue)],
    ) {
    }

    pub(crate) async fn hook_resume<F>(_: &str, resume: F) -> Result<Hook, WorldError>
    where
        F: Future<Output = Result<Hook, WorldError>>,
    {
        resume.await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_names_are_the_function() {
        assert_eq!(display_name("workflow//app/flows//order"), "order");
        assert_eq!(display_name("step//./src/jobs//charge/inner"), "inner");
        assert_eq!(display_name("plain"), "plain");
    }
}
