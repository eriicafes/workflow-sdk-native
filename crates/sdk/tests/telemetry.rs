//! OpenTelemetry spans and metrics of starts, deliveries, workflows, steps,
//! World calls and hook resumes, read from an in-memory exporter.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::sync::OnceLock;
use std::time::Duration;

use opentelemetry::trace::{SpanKind, Status, TraceContextExt, Tracer, TracerProvider as _};
use opentelemetry::{Context, Value, global};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
mod support;

use support::AppendOnlyWorld;
use workflow::{Client, Registry, step, workflow};

#[step]
async fn add(a: u32, b: u32) -> u32 {
    a + b
}

#[workflow]
async fn sum(a: u32, b: u32) -> u32 {
    add(a, b).await
}

#[step]
async fn refuse(reason: String) -> Result<u32, workflow::Error> {
    Err(workflow::FatalError::new(workflow::Error::named("RefusedError", reason)).into())
}

#[workflow]
async fn refuses(reason: String) -> Result<u32, workflow::Error> {
    refuse(reason).await
}

#[workflow]
async fn parent(a: u32) -> Result<u32, workflow::Error> {
    let child = workflow::start(sum, (a, 1)).await?;
    child.return_value().await
}

#[workflow]
async fn waits(token: String) -> Result<bool, workflow::Error> {
    workflow::create_hook_with::<bool>(workflow::HookOptions {
        token: Some(token),
        ..Default::default()
    })
    .await
}

#[step]
async fn log_lines(count: u32) -> Result<(), workflow::Error> {
    let log = workflow::step::writer("log").await?;
    for line in 0..count {
        log.write_value(&line).await?;
    }
    log.close().await
}

#[workflow]
async fn logs(count: u32) -> Result<(), workflow::Error> {
    log_lines(count).await
}

struct Telemetry {
    spans: InMemorySpanExporter,
    metrics: InMemoryMetricExporter,
    meters: SdkMeterProvider,
    tracers: SdkTracerProvider,
}

/// Installs the global tracer, meter and propagator, once for the binary.
fn telemetry() -> &'static Telemetry {
    static TELEMETRY: OnceLock<Telemetry> = OnceLock::new();
    TELEMETRY.get_or_init(|| {
        let spans = InMemorySpanExporter::default();
        let tracers = SdkTracerProvider::builder()
            .with_simple_exporter(spans.clone())
            .build();
        global::set_tracer_provider(tracers.clone());
        let metrics = InMemoryMetricExporter::default();
        let meters = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(metrics.clone()).build())
            .build();
        global::set_meter_provider(meters.clone());
        global::set_text_map_propagator(TraceContextPropagator::new());
        Telemetry {
            spans,
            metrics,
            meters,
            tracers,
        }
    })
}

fn attribute<'a>(span: &'a SpanData, key: &str) -> Option<&'a Value> {
    span.attributes
        .iter()
        .rev()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| &kv.value)
}

fn has(span: &SpanData, key: &str, value: impl Into<Value>) -> bool {
    attribute(span, key) == Some(&value.into())
}

/// The finished spans of the run `run_id`, once one named `last` ended.
async fn spans_of(run_id: &str, last: &str) -> Vec<SpanData> {
    spans_until(run_id, |spans| {
        spans.iter().any(|span| span.name.starts_with(last))
    })
    .await
}

/// The finished spans of a run once `done` holds for them.
async fn spans_until(run_id: &str, done: impl Fn(&[SpanData]) -> bool) -> Vec<SpanData> {
    for _ in 0..500 {
        let all = telemetry().spans.get_finished_spans().unwrap();
        let mine: Vec<SpanData> = all
            .iter()
            .filter(|span| has(span, "workflow.run.id", run_id.to_owned()))
            .cloned()
            .collect();
        if done(&mine) {
            return mine;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("run {run_id} did not record the spans looked for");
}

/// Reports whether two span contexts name the same span, wherever each was
/// read from.
fn same(a: &opentelemetry::trace::SpanContext, b: &opentelemetry::trace::SpanContext) -> bool {
    a.trace_id() == b.trace_id() && a.span_id() == b.span_id()
}

fn named<'a>(spans: &'a [SpanData], name: &str) -> Vec<&'a SpanData> {
    spans.iter().filter(|span| span.name == name).collect()
}

fn one<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    let found = named(spans, name);
    assert!(!found.is_empty(), "no span {name} in {:?}", names(spans));
    found[0]
}

fn names(spans: &[SpanData]) -> Vec<String> {
    spans.iter().map(|span| span.name.to_string()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_step_run_records_its_spans_and_the_step_duration() {
    let telemetry = telemetry();
    let world = AppendOnlyWorld::new(Registry::registered());
    let client = Client::new(world.clone());
    // The run is started inside a span of the caller's.
    let tracer = telemetry.tracers.tracer("test");
    let caller = tracer.start("caller");
    let cx = Context::current_with_span(caller);
    let run = {
        let _guard = cx.clone().attach();
        client.start(sum, (1, 2)).await.unwrap()
    };
    cx.span().end();
    assert_eq!(run.return_value().await.unwrap(), 3);
    let spans = spans_of(run.run_id(), "workflow.execute").await;

    let start = one(&spans, "workflow.start sum");
    assert_eq!(
        start.span_context.trace_id(),
        cx.span().span_context().trace_id()
    );
    assert!(has(start, "workflow.operation", "start"));

    // Each delivery is its own trace, linked to the start.
    let execute = one(&spans, "workflow.execute sum");
    assert_eq!(execute.span_kind, SpanKind::Consumer);
    assert!(has(execute, "workflow.trace.mode", "linked"));
    assert!(has(execute, "workflow.trace.propagated", true));
    assert!(has(execute, "messaging.operation.type", "process"));
    assert!(attribute(execute, "messaging.destination.name").is_some());
    assert!(
        execute
            .links
            .links
            .iter()
            .any(|link| same(&link.span_context, &start.span_context)),
        "the delivery links to the start"
    );

    let name = format!("workflow.run {}", sum_name(&run).await);
    let held = named(&spans, &name)
        .into_iter()
        .find(|span| has(span, "workflow.run.status", "completed"))
        .expect("the workflow that returned has a span");
    assert!(matches!(attribute(held, "workflow.events.count"), Some(Value::I64(n)) if *n > 0));
    let execute = spans
        .iter()
        .find(|span| span.span_context.span_id() == held.parent_span_id)
        .expect("the workflow's span is a child of its delivery's");
    assert!(execute.name.starts_with("workflow.execute"));

    let step = one(&spans, "step.execute add");
    assert!(has(step, "step.status", "completed"));
    assert!(has(step, "step.attempt", 1i64));
    assert!(has(step, "step.max_retries", 3i64));
    assert!(attribute(step, "step.id").is_some());
    // The run's first step carries the latency the core measured. Its
    // optimizations depend on whether the run's first delivery took the
    // turbo path: the queue may deliver the message before this World
    // records the run's creation, and the retried delivery isn't turbo.
    assert!(matches!(attribute(step, "step.ttfs_ms"), Some(Value::I64(n)) if *n >= 0));
    assert!(matches!(attribute(step, "step.rsfs_ms"), Some(Value::I64(n)) if *n >= 0));
    assert!(matches!(
        attribute(step, "step.latency_optimizations"),
        Some(Value::Array(opentelemetry::Array::String(names))) if !names.is_empty()
    ));
    assert_eq!(step.parent_span_id, execute.span_context.span_id());
    // The step's own code runs in a child span.
    let all = telemetry.spans.get_finished_spans().unwrap();
    assert!(
        all.iter().any(|span| span.name == "step.execute"
            && span.parent_span_id == step.span_context.span_id())
    );

    // World calls have spans of their own under the delivery.
    let completed = one(&spans, "world.events.create run_completed");
    assert_eq!(completed.parent_span_id, execute.span_context.span_id());
    assert!(has(
        completed,
        "rpc.method",
        "world.events.create run_completed"
    ));

    telemetry.meters.force_flush().unwrap();
    let metrics = telemetry.metrics.get_finished_metrics().unwrap();
    assert!(
        metrics
            .iter()
            .any(|resource| resource.scope_metrics().any(|scope| {
                scope.scope().name() == "workflow"
                    && scope
                        .metrics()
                        .any(|metric| metric.name() == "workflow.step.execute.duration")
            })),
        "the step's duration is recorded"
    );
}

/// The workflow's registered name, read from the run.
async fn sum_name<T>(run: &workflow::Run<T>) -> String {
    run.workflow_name().await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_writes_and_reads_record_client_spans() {
    telemetry();
    let world = AppendOnlyWorld::new(Registry::registered());
    let client = Client::new(world.clone());
    let run = client.start(logs, 3).await.unwrap();
    run.return_value().await.unwrap();
    let lines = run
        .get_readable::<u32>(
            workflow::WorkflowReadableStreamOptions::namespace("log").start_index(1),
        )
        .unwrap()
        .read_all()
        .await
        .unwrap();
    assert_eq!(lines, [1, 2]);
    let spans = spans_of(run.run_id(), "workflow.stream.read.complete").await;
    let stream = format!("{}_user_bG9n", run.run_id().replacen("wrun_", "strm_", 1));
    let flushes = named(&spans, "workflow.stream.flush");
    assert!(!flushes.is_empty(), "{:?}", names(&spans));
    let chunks: i64 = flushes
        .iter()
        .map(
            |span| match attribute(span, "workflow.stream.flush.chunks") {
                Some(Value::I64(chunks)) => *chunks,
                other => panic!("{other:?}"),
            },
        )
        .sum();
    assert_eq!(chunks, 3);
    for name in [
        "workflow.stream.flush",
        "workflow.stream.close",
        "workflow.stream.read",
        "workflow.stream.read.complete",
    ] {
        let span = one(&spans, name);
        assert_eq!(span.span_kind, SpanKind::Client, "{name}");
        assert!(has(span, "workflow.stream.name", stream.clone()), "{name}");
    }
    assert!(has(
        one(&spans, "workflow.stream.close"),
        "workflow.stream.operation",
        "close"
    ));
    let read = one(&spans, "workflow.stream.read");
    assert!(has(read, "workflow.stream.start_index", 1i64));
    let complete = one(&spans, "workflow.stream.read.complete");
    assert!(has(complete, "workflow.stream.read.chunks", 2i64));
    assert!(has(complete, "workflow.stream.operation", "read_complete"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_run_records_its_errors() {
    telemetry();
    let world = AppendOnlyWorld::new(Registry::registered());
    let client = Client::new(world.clone());
    let run = client.start(refuses, "no".to_owned()).await.unwrap();
    let error = run.return_value().await.unwrap_err();
    assert_eq!(error.name(), "RefusedError");
    let spans = spans_of(run.run_id(), "workflow.execute").await;

    let step = one(&spans, "step.execute refuse");
    assert!(has(step, "step.status", "failed"));
    assert!(has(step, "step.fatal_error", true));
    assert!(has(step, "step.error.name", "RefusedError"));
    assert!(has(step, "error.category", "fatal"));
    assert!(matches!(step.status, Status::Error { .. }));

    let name = format!("workflow.run {}", run.workflow_name().await.unwrap());
    let held = named(&spans, &name)
        .into_iter()
        .find(|span| has(span, "workflow.run.status", "failed"))
        .expect("the workflow that failed has a span");
    assert!(matches!(held.status, Status::Error { .. }));
    one(&spans, "world.events.create run_failed");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_run_is_started_and_traced_from_its_parent() {
    telemetry();
    let world = AppendOnlyWorld::new(Registry::registered());
    let client = Client::new(world.clone());
    let run = client.start(parent, 41).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), 42);
    let parent_spans = spans_of(run.run_id(), "workflow.execute").await;
    let all = telemetry().spans.get_finished_spans().unwrap();
    // The child's start runs in the code of a step of the parent.
    let step_code: Vec<&SpanData> = all
        .iter()
        .filter(|span| {
            span.name == "step.execute"
                && parent_spans
                    .iter()
                    .any(|step| step.span_context.span_id() == span.parent_span_id)
        })
        .collect();
    let child_start = all
        .iter()
        .find(|span| {
            span.name == "workflow.start sum"
                && step_code
                    .iter()
                    .any(|code| code.span_context.span_id() == span.parent_span_id)
        })
        .expect("the child's start is a span of the parent's step");
    let Some(Value::String(child_id)) = attribute(child_start, "workflow.run.id") else {
        panic!("the child's start names its run");
    };
    let child = spans_of(child_id.as_str(), "workflow.execute").await;
    let execute = one(&child, "workflow.execute sum");
    assert!(
        execute
            .links
            .links
            .iter()
            .any(|link| same(&link.span_context, &child_start.span_context)),
        "the child's delivery links to its start"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn hook_resumes_record_the_hook_they_reach() {
    telemetry();
    let world = AppendOnlyWorld::new(Registry::registered());
    let client = Client::new(world.clone());
    let token = format!("telemetry:{}", std::process::id());
    let run = client.start(waits, token.clone()).await.unwrap();
    // The hook exists once the run's first delivery ended.
    let mut resumed = Err(workflow::Error::new("not yet"));
    for _ in 0..500 {
        resumed = client.resume_hook(&token, &true).await;
        if resumed.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    resumed.unwrap();
    assert!(run.return_value().await.unwrap());

    // The resumed delivery's span ends after the run's last write.
    let spans = spans_until(run.run_id(), |spans| {
        !named(spans, "hook.resume").is_empty() && named(spans, "workflow.execute waits").len() >= 2
    })
    .await;
    let resume = named(&spans, "hook.resume")
        .into_iter()
        .find(|span| has(span, "workflow.hook.found", true))
        .expect("a resume found the hook");
    assert!(has(resume, "workflow.hook.token", token.clone()));
    assert!(attribute(resume, "workflow.hook.id").is_some());

    // Every delivery of the run links to its start, the resumed one too.
    let start = one(&spans, "workflow.start waits");
    let deliveries = named(&spans, "workflow.execute waits");
    assert!(deliveries.len() >= 2, "{:?}", names(&spans));
    for delivery in deliveries {
        assert!(
            delivery
                .links
                .links
                .iter()
                .any(|link| same(&link.span_context, &start.span_context)),
            "each delivery links to the start"
        );
    }

    // A resume of a token no hook holds records that it found none.
    let missing = format!("telemetry:missing:{}", std::process::id());
    assert!(client.resume_hook(&missing, &true).await.is_err());
    let all = telemetry().spans.get_finished_spans().unwrap();
    let missed = all
        .iter()
        .find(|span| {
            span.name == "hook.resume" && has(span, "workflow.hook.token", missing.clone())
        })
        .expect("the missed resume has a span");
    assert!(has(missed, "workflow.hook.found", false));
    assert!(matches!(missed.status, Status::Error { .. }));
}

#[test]
fn spans_are_recorded_under_the_workflow_tracer() {
    let telemetry = telemetry();
    // A span the test makes itself is under its own scope, so the SDK's
    // scope is told apart.
    let tracer = telemetry.tracers.tracer("other");
    tracer.in_span("x", |_| {});
    let spans = telemetry.spans.get_finished_spans().unwrap();
    assert!(spans.iter().all(|span| {
        span.name == "x" || span.name == "caller" || span.instrumentation_scope.name() == "workflow"
    }));
}
