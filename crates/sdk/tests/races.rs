//! Steps raced against durable sleeps, then awaited: a step started once
//! runs once, and its result is reused when the workflow awaits it again,
//! whichever side wins the race, with inline and with queued steps. And
//! the `join!`, `try_join!` and `select!` macros in workflow code.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::Duration;

use workflow::future::{Either, any, race, select, timeout};
mod support;

use support::AppendOnlyWorld;
use workflow::worlds::{EventsListInput, Storage};
use workflow::{Limits, Registry, step, workflow};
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

/// A step that takes this many milliseconds or more also waits for the
/// [`release`] of its key.
const HELD: u64 = 1_000;

/// The keys of the held steps the workflow let end.
static RELEASED: Mutex<Option<HashSet<String>>> = Mutex::new(None);

/// Lets the held step of `key` end. Workflow code calls it once the step
/// lost its race, so the step loses however slow the machine is.
fn release(key: &str) {
    RELEASED
        .lock()
        .unwrap()
        .get_or_insert_with(HashSet::new)
        .insert(key.to_owned());
}

async fn released(key: &str) {
    while !RELEASED
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|released| released.contains(key))
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Counts a run of `key`, waits `millis`, and for its release from [`HELD`]
/// on, and returns `millis`.
#[step]
async fn counted(key: String, millis: u64) -> Result<u64, workflow::Error> {
    *RUNS
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .entry(key.clone())
        .or_default() += 1;
    tokio::time::sleep(Duration::from_millis(millis)).await;
    if millis >= HELD {
        released(&key).await;
    }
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
    let work = std::pin::pin!(counted(key.clone(), step_ms));
    let (winner, value) = match select(work, workflow::sleep(Duration::from_millis(sleep_ms))).await
    {
        Either::Left((value, _)) => ("step", value?),
        // The step still runs: awaiting it takes its result.
        Either::Right(((), work)) => {
            release(&key);
            ("sleep", work.await?)
        }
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
    release(&format!("{key}:race"));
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
    release(&format!("{key}:any"));
    trace.push(format!("any:{anyone}"));
    // `timeout` of a step awaited by reference, then awaited again.
    let mut work = counted(format!("{key}:timeout"), step_ms);
    let timed = match timeout(Duration::from_millis(sleep_ms), &mut work).await {
        Ok(value) => {
            value?;
            "step"
        }
        Err(_) => {
            release(&format!("{key}:timeout"));
            work.await?;
            "sleep"
        }
    };
    trace.push(format!("timeout:{timed}"));
    // A guarded race of a step with a sleep, then an await of the step.
    let work = std::pin::pin!(counted(format!("{key}:scope"), step_ms));
    let scoped = {
        let controller = workflow::AbortController::new();
        let _abort = controller.abort_on_drop();
        match select(work, workflow::sleep(Duration::from_millis(sleep_ms))).await {
            Either::Left((value, _)) => value.map(|_| "step"),
            Either::Right(((), work)) => {
                release(&format!("{key}:scope"));
                work.await.map(|_| "sleep")
            }
        }
    }?;
    trace.push(format!("scope:{scoped}"));
    workflow::sleep(Duration::from_millis(1)).await;
    Ok(trace)
}

/// Fails with `message`, once `held` is released when there is one.
#[step]
async fn fail_after(held: Option<String>, message: String) -> Result<u64, workflow::Error> {
    if let Some(key) = held {
        released(&key).await;
    }
    Err(workflow::FatalError::new(workflow::Error::new(message)).into())
}

/// Joins and selects futures of different types with the macros, and
/// joins steps where a later one fails first.
#[workflow]
async fn macros(key: String) -> Result<Vec<String>, workflow::Error> {
    let mut trace = Vec::new();
    let (value, ()) = workflow::join!(
        counted(format!("{key}:join"), 10),
        workflow::sleep(Duration::from_millis(5)),
    );
    trace.push(format!("join:{}", value?));
    let (value, uuid) = workflow::try_join!(counted(format!("{key}:try"), 1), async {
        Ok(workflow::uuid().len())
    })?;
    trace.push(format!("try_join:{value}:{uuid}"));
    let slow = format!("{key}:slow");
    let failed = workflow::try_join!(
        fail_after(Some(slow.clone()), "slow".into()),
        fail_after(None, "fast".into())
    );
    release(&slow);
    trace.push(format!("try_join:{}", failed.unwrap_err().message()));
    let picked = workflow::select! {
        value = counted(format!("{key}:select"), 0) => format!("step:{}", value?),
        () = workflow::sleep(Duration::from_secs(3600)) => "sleep".to_owned(),
    };
    trace.push(format!("select:{picked}"));
    // Both are ready at once: the first in order wins.
    let first = workflow::select! {
        one = async { 1 } => one,
        two = async { 2 } => two,
    };
    trace.push(format!("biased:{first}"));
    let first = format!("{key}:first");
    let joined = workflow::future::try_join_all([
        fail_after(Some(first.clone()), "first".into()),
        fail_after(None, "second".into()),
    ])
    .await;
    release(&first);
    trace.push(format!("try_join_all:{}", joined.unwrap_err().message()));
    workflow::sleep(Duration::from_millis(1)).await;
    Ok(trace)
}

/// A module that imports Tokio's `join!`, `select!` and `try_join!`: a bare
/// macro in a workflow body is still the SDK's.
mod tokio_names {
    // The workflow body's own import shadows these.
    #[allow(unused_imports)]
    use tokio::{join, select, try_join};

    use super::{counted, fail_after, release};
    use workflow::workflow;

    /// Joins, try-joins and selects with the bare macros.
    #[workflow]
    pub async fn bare_macros(key: String) -> Result<Vec<String>, workflow::Error> {
        let mut trace = Vec::new();
        let (value, ()) = join!(
            counted(format!("{key}:join"), 10),
            workflow::sleep(std::time::Duration::from_millis(5)),
        );
        trace.push(format!("join:{}", value?));
        let slow = format!("{key}:slow");
        let failed = try_join!(
            fail_after(Some(slow.clone()), "slow".into()),
            fail_after(None, "fast".into())
        );
        release(&slow);
        trace.push(format!("try_join:{}", failed.unwrap_err().message()));
        // Both are ready at once: the SDK's picks the first every time,
        // where Tokio's would pick at random.
        let mut picks = String::new();
        for _ in 0..16 {
            let pick = select! {
                one = async { 1 } => one,
                two = async { 2 } => two,
            };
            picks.push_str(&pick.to_string());
        }
        trace.push(format!("select:{picks}"));
        workflow::sleep(std::time::Duration::from_millis(1)).await;
        Ok(trace)
    }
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

fn worker(max_inline_steps: u32) -> AppendOnlyWorld {
    let registry = Registry::registered().limits(Limits {
        max_inline_steps: Some(max_inline_steps),
        ..Limits::default()
    });
    AppendOnlyWorld::new(registry)
}

async fn select_case(key: &str, inline: u32, step_ms: u64, sleep_ms: u64, winner: &str) {
    let world = worker(inline);
    let run = workflow::start_on(
        &world,
        select_then_await,
        (key.to_owned(), step_ms, sleep_ms),
    )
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
    select_case("inline-step-first", 3, 0, 3_600_000, "step").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn inline_step_loses_then_is_awaited() {
    select_case("inline-sleep-first", 3, 1_500, 100, "sleep").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queued_step_wins_then_is_awaited() {
    select_case("queued-step-first", 0, 0, 3_600_000, "step").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queued_step_loses_then_is_awaited() {
    // A queued wait's timer is delayed by whole seconds, as the Workflow
    // SDK's, so the step outlasts the second its sleep's timer takes.
    select_case("queued-sleep-first", 0, 2_500, 100, "sleep").await;
}

async fn combinators_case(key: &str, inline: u32, step_ms: u64, sleep_ms: u64, winner: &str) {
    let world = worker(inline);
    let run = workflow::start_on(
        &world,
        race_any_timeout,
        (key.to_owned(), step_ms, sleep_ms),
    )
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
    combinators_case("combinators-inline-step", 3, 0, 3_600_000, "step").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn combinators_with_inline_steps_that_lose() {
    combinators_case("combinators-inline-sleep", 3, 1_000, 100, "sleep").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn combinators_with_queued_steps_that_win() {
    combinators_case("combinators-queued-step", 0, 0, 3_600_000, "step").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn combinators_with_queued_steps_that_lose() {
    // A queued wait's timer is delayed by whole seconds, as the Workflow
    // SDK's, so the step outlasts the second its sleep's timer takes.
    combinators_case("combinators-queued-sleep", 0, 2_500, 100, "sleep").await;
}

async fn macros_case(key: &str, inline: u32) {
    let world = worker(inline);
    let run = workflow::start_on(&world, macros, key.to_owned())
        .await
        .unwrap();
    let trace = tokio::time::timeout(Duration::from_secs(60), run.return_value())
        .await
        .expect("the run ends")
        .unwrap();
    assert_eq!(
        trace,
        [
            "join:10",
            "try_join:1:36",
            "try_join:fast",
            "select:step:0",
            "biased:1",
            "try_join_all:second",
        ],
        "{key}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn macros_with_inline_steps() {
    macros_case("macros-inline", 3).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn macros_with_queued_steps() {
    macros_case("macros-queued", 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bare_macros_are_the_sdks_despite_tokio_imports() {
    let world = worker(3);
    let run = workflow::start_on(&world, tokio_names::bare_macros, "bare-macros".to_owned())
        .await
        .unwrap();
    let trace = tokio::time::timeout(Duration::from_secs(60), run.return_value())
        .await
        .expect("the run ends")
        .unwrap();
    assert_eq!(
        trace,
        [
            "join:10".to_owned(),
            "try_join:fast".to_owned(),
            format!("select:{}", "1".repeat(16)),
        ]
    );
}
