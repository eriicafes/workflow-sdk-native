//! Steps raced against durable sleeps, then awaited: a step started once
//! runs once, and its result is reused when the workflow awaits it again,
//! whichever side wins the race, with inline and with queued steps.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use workflow::future::{Either, any, race, select, timeout};
mod support;

use support::AppendOnlyWorld;
use workflow::worlds::{EventsListInput, Storage};
use workflow::{Client, Limits, Registry, step, workflow};
use workflow_sdk_rs_core::protocol::event::EventKind;
use workflow_sdk_rs_core::protocol::ids::RunId;

/// How many times each key's step body ran.
static RUNS: Mutex<Option<HashMap<String, u32>>> = Mutex::new(None);

fn runs(key: &str) -> u32 {
    RUNS.lock()
        .unwrap()
        .as_ref()
        .and_then(|runs| runs.get(key).copied())
        .unwrap_or(0)
}

/// Counts a run of `key`, waits `millis`, and returns `millis`.
#[step]
async fn counted(key: String, millis: u64) -> Result<u64, workflow::Error> {
    *RUNS
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .entry(key)
        .or_default() += 1;
    tokio::time::sleep(Duration::from_millis(millis)).await;
    Ok(millis)
}

/// Races a step taking `step_ms` against a sleep of `sleep_ms`, then awaits
/// the step, and returns which side won and the step's value.
#[workflow]
async fn select_then_await(
    key: String,
    step_ms: u64,
    sleep_ms: u64,
) -> Result<(String, u64), workflow::Error> {
    let mut work = counted(key, step_ms);
    let (winner, value) =
        match select(&mut work, workflow::sleep(Duration::from_millis(sleep_ms))).await {
            Either::Left(value) => ("step", value?),
            // The step still runs: awaiting it takes its result.
            Either::Right(()) => ("sleep", work.await?),
        };
    // A step after the race replays the log past it.
    workflow::sleep(Duration::from_millis(1)).await;
    Ok((winner.to_owned(), value))
}

/// Like [`select_then_await`], but awaits a step started before the race
/// that the race does not include, and reaches the step's result again by
/// re-awaiting a boxed race future that already lost.
#[workflow]
async fn race_any_timeout(
    key: String,
    step_ms: u64,
    sleep_ms: u64,
) -> Result<Vec<String>, workflow::Error> {
    let mut trace = Vec::new();
    // `race` of a step and a sleep.
    let raced = race([
        Box::pin(async {
            counted(format!("{key}:race"), step_ms).await?;
            Ok::<_, workflow::Error>("step")
        }) as std::pin::Pin<Box<dyn std::future::Future<Output = _>>>,
        Box::pin(async {
            workflow::sleep(Duration::from_millis(sleep_ms)).await;
            Ok("sleep")
        }),
    ])
    .await?;
    trace.push(format!("race:{raced}"));
    // `any` of a step and a sleep.
    let anyone = any([
        Box::pin(async {
            counted(format!("{key}:any"), step_ms).await?;
            Ok::<_, workflow::Error>("step")
        }) as std::pin::Pin<Box<dyn std::future::Future<Output = _>>>,
        Box::pin(async {
            workflow::sleep(Duration::from_millis(sleep_ms)).await;
            Ok("sleep")
        }),
    ])
    .await
    .map_err(|errors| errors.into_errors().remove(0))?;
    trace.push(format!("any:{anyone}"));
    // `timeout` of a step awaited by reference, then awaited again.
    let mut work = counted(format!("{key}:timeout"), step_ms);
    let timed = match timeout(Duration::from_millis(sleep_ms), &mut work).await {
        Ok(value) => {
            value?;
            "step"
        }
        Err(_) => {
            work.await?;
            "sleep"
        }
    };
    trace.push(format!("timeout:{timed}"));
    // A guarded race of a step with a sleep, then an await of the step.
    let mut work = counted(format!("{key}:scope"), step_ms);
    let scoped = {
        let controller = workflow::AbortController::new();
        let _abort = controller.abort_on_drop();
        match select(&mut work, workflow::sleep(Duration::from_millis(sleep_ms))).await {
            Either::Left(value) => value.map(|_| "step"),
            Either::Right(()) => work.await.map(|_| "sleep"),
        }
    }?;
    trace.push(format!("scope:{scoped}"));
    workflow::sleep(Duration::from_millis(1)).await;
    Ok(trace)
}

/// How many attempts of steps the run's log started.
async fn starts(world: &AppendOnlyWorld, run_id: &str) -> usize {
    let input = EventsListInput {
        run_id: RunId(run_id.to_owned()),
        ..Default::default()
    };
    let events = world.events().list(input).await.unwrap().data;
    events
        .iter()
        .filter(|event| matches!(event.kind, EventKind::StepStarted(_)))
        .count()
}

fn worker(max_inline_steps: u32) -> (AppendOnlyWorld, Client) {
    let registry = Registry::registered().limits(Limits {
        max_inline_steps: Some(max_inline_steps),
        ..Limits::default()
    });
    let world = AppendOnlyWorld::new(registry);
    let client = Client::new(world.clone());
    (world, client)
}

async fn select_case(key: &str, inline: u32, step_ms: u64, sleep_ms: u64, winner: &str) {
    let (world, client) = worker(inline);
    let run = client
        .start(select_then_await, (key.to_owned(), step_ms, sleep_ms))
        .await
        .unwrap();
    let (won, value) = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the run ends")
        .unwrap();
    assert_eq!(
        starts(&world, run.run_id()).await,
        1,
        "{key}: one attempt starts"
    );
    assert_eq!((won.as_str(), value), (winner, step_ms), "{key}");
    assert_eq!(runs(key), 1, "{key}: the step's body runs once");
}

#[tokio::test(flavor = "multi_thread")]
async fn inline_step_wins_then_is_awaited() {
    select_case("inline-step-first", 3, 0, 5_000, "step").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn inline_step_loses_then_is_awaited() {
    select_case("inline-sleep-first", 3, 1_500, 100, "sleep").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queued_step_wins_then_is_awaited() {
    select_case("queued-step-first", 0, 0, 5_000, "step").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queued_step_loses_then_is_awaited() {
    // A queued wait's timer is delayed by whole seconds, as the Workflow
    // SDK's, so the step outlasts the second its sleep's timer takes.
    select_case("queued-sleep-first", 0, 2_500, 100, "sleep").await;
}

async fn combinators_case(key: &str, inline: u32, step_ms: u64, sleep_ms: u64, winner: &str) {
    let (world, client) = worker(inline);
    let run = client
        .start(race_any_timeout, (key.to_owned(), step_ms, sleep_ms))
        .await
        .unwrap();
    let trace = tokio::time::timeout(Duration::from_secs(60), run.return_value())
        .await
        .expect("the run ends")
        .unwrap();
    let expected: Vec<String> = ["race", "any", "timeout", "scope"]
        .iter()
        .map(|name| format!("{name}:{winner}"))
        .collect();
    assert_eq!(trace, expected, "{key}");
    for name in ["race", "any", "timeout", "scope"] {
        assert_eq!(runs(&format!("{key}:{name}")), 1, "{key}:{name} runs once");
    }
    assert_eq!(
        starts(&world, run.run_id()).await,
        4,
        "{key}: one attempt each"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn combinators_with_inline_steps_that_win() {
    combinators_case("combinators-inline-step", 3, 0, 5_000, "step").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn combinators_with_inline_steps_that_lose() {
    combinators_case("combinators-inline-sleep", 3, 1_000, 100, "sleep").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn combinators_with_queued_steps_that_win() {
    combinators_case("combinators-queued-step", 0, 0, 5_000, "step").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn combinators_with_queued_steps_that_lose() {
    // A queued wait's timer is delayed by whole seconds, as the Workflow
    // SDK's, so the step outlasts the second its sleep's timer takes.
    combinators_case("combinators-queued-sleep", 0, 2_500, 100, "sleep").await;
}
