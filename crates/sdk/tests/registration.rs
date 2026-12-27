//! Worlds run the workflows and steps their registry lists.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

mod support;

use support::AppendOnlyWorld;
use workflow::{Client, Registry, StepEntry, Workflow, step, step_entry, workflow};

mod math {
    use workflow::{step, workflow};

    #[step]
    pub async fn times_two(value: u32) -> u32 {
        value * 2
    }

    #[workflow]
    pub async fn four() -> u32 {
        times_two(2).await
    }
}

#[step]
async fn plus_one(value: u32) -> u32 {
    value + 1
}

#[workflow]
async fn double(value: u32) -> u32 {
    math::times_two(value).await
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_runners_run_what_they_list() {
    let registry = Registry::new()
        .workflow(double)
        .step(step_entry!(math::times_two));
    let world = AppendOnlyWorld::new(registry);
    let client = Client::new(world.clone());
    let run = client.start(double, 21).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), 42);
    workflow::worlds::World::close(&world).await.unwrap();
}

#[test]
fn step_entries_are_named_after_their_module() {
    assert_eq!(
        step_entry!(math::times_two).name,
        "step//registration/math//times_two"
    );
    assert_eq!(math::four::NAME, "workflow//registration/math//four");
    assert_eq!(step_entry!(plus_one).max_retries, None);
}

static FIRST: StepEntry = StepEntry {
    name: "step//shared//name",
    max_retries: None,
    run: |_| Box::pin(async { unreachable!() }),
};

static SECOND: StepEntry = StepEntry {
    name: "step//shared//name",
    max_retries: None,
    run: |_| Box::pin(async { unreachable!() }),
};

#[test]
fn a_step_can_be_added_twice() {
    Registry::new().step(&FIRST).step(&FIRST);
}

#[test]
#[should_panic(expected = "step//shared//name")]
fn duplicate_names_are_refused() {
    Registry::new().step(&FIRST).step(&SECOND);
}
