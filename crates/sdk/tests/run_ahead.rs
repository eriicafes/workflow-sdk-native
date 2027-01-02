//! Steps in a row on a World with transactions, which start while the outcomes of
//! earlier ones are still being written.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::time::Duration;

mod support;

use support::AppendOnlyWorld;
use workflow::worlds::{EventsListInput, Storage};
use workflow::{Limits, Registry, step, workflow};
use workflow_sdk_rs_core::protocol::event::EventKind;
use workflow_sdk_rs_core::protocol::ids::RunId;

/// How many steps of each key ran.
static CALLS: Mutex<Option<HashMap<String, u32>>> = Mutex::new(None);

fn calls(key: &str) -> u32 {
    let calls = CALLS.lock().unwrap();
    calls
        .as_ref()
        .and_then(|calls| calls.get(key).copied())
        .unwrap_or(0)
}

#[step]
async fn next(key: String, value: u32) -> Result<u32, workflow::Error> {
    let mut calls = CALLS.lock().unwrap();
    *calls
        .get_or_insert_with(HashMap::new)
        .entry(key)
        .or_default() += 1;
    Ok(value + 1)
}

#[workflow]
async fn sequence(key: String, steps: u32) -> Result<u32, workflow::Error> {
    let mut value = 0;
    for _ in 0..steps {
        value = next(key.clone(), value).await?;
    }
    Ok(value)
}

fn world(depth: Option<u32>) -> AppendOnlyWorld {
    let registry = Registry::registered().limits(Limits {
        run_ahead_depth: depth,
        ..Limits::default()
    });
    AppendOnlyWorld::new(registry)
}

async fn eventually(done: impl Fn() -> bool, what: &str) {
    let waited = async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), waited)
        .await
        .unwrap_or_else(|_| panic!("not in 20s: {what}"));
}

/// The steps the run completed, in the log's order, each of which must
/// complete once, after it started and before the next one starts.
async fn completed(world: &AppendOnlyWorld, run_id: &str) -> usize {
    let log = world
        .events()
        .list(EventsListInput {
            run_id: RunId::from(run_id),
            ..EventsListInput::default()
        })
        .await
        .unwrap();
    let mut started = None;
    let mut completed = Vec::new();
    for event in log.data {
        let id = event.correlation_id.clone();
        match event.kind {
            EventKind::StepStarted(_) => {
                assert!(
                    started.is_none() || started.as_ref() == Some(&id),
                    "a step starts early"
                );
                started = Some(id);
            }
            EventKind::StepCompleted(_) => {
                assert_eq!(
                    started.take().as_ref(),
                    Some(&id),
                    "a step completes before it starts"
                );
                assert!(!completed.contains(&id), "a step completes twice");
                completed.push(id);
            }
            _ => {}
        }
    }
    completed.len()
}

/// A delivery runs steps while a write commits, at most the run-ahead depth
/// past the last recorded outcome, and writes their outcomes in order.
#[tokio::test(flavor = "multi_thread")]
async fn steps_run_ahead_of_a_commit() {
    for (depth, ahead) in [(None, 11), (Some(3), 4), (Some(0), 1)] {
        let key = format!("depth {depth:?}");
        let world = world(depth);
        let gate = world.gate_outcomes();
        let run = workflow::start_on(&world, sequence, (key.clone(), 30))
            .await
            .unwrap();
        eventually(|| calls(&key) >= ahead, &key).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(calls(&key), ahead, "{key}: steps while a commit waits");
        assert_eq!(gate.commits.load(Ordering::SeqCst), 1, "{key}: commits");
        gate.open();
        assert_eq!(run.return_value().await.unwrap(), 30, "{key}");
        assert_eq!(calls(&key), 30, "{key}: each step runs once");
        assert_eq!(completed(&world, run.run_id()).await, 30, "{key}");
        if depth.is_none() {
            let largest = gate.largest.load(Ordering::SeqCst);
            assert!(largest >= 4, "outcomes that waited commit together");
        }
    }
}

/// A write that fails under steps that ran ahead is made again, and none of
/// them runs twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_commit_is_made_again_under_the_steps_ahead_of_it() {
    let world = world(None);
    let gate = world.gate_outcomes();
    let run = workflow::start_on(&world, sequence, ("failed".to_owned(), 20))
        .await
        .unwrap();
    eventually(|| calls("failed") == 11, "the steps ahead of the commit").await;
    gate.fail();
    let value = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the run ends");
    assert_eq!(value.unwrap(), 20);
    assert_eq!(calls("failed"), 20, "each step runs once");
    assert_eq!(completed(&world, run.run_id()).await, 20);
}
