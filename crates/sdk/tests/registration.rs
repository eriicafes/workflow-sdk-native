//! Workers run the workflows and steps their runners list.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use workflow::testing::TestWorld;
use workflow::{Runners, StepEntry, Worker, step, step_entry, workflow};

mod math {
    use workflow::step;

    #[step]
    pub async fn times_two(value: u32) -> u32 {
        value * 2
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
    let world = TestWorld::new();
    let runners = Runners::new()
        .workflow(double)
        .step(step_entry!(math::times_two));
    let worker = Worker::with_runners(world.clone(), runners).unwrap();
    let client = worker.client();
    tokio::spawn({
        let worker = worker.clone();
        async move { worker.run().await }
    });
    let run = client.start(double, 21).await.unwrap();
    assert_eq!(run.result().await.unwrap(), 42);
    world.close();
}

#[test]
fn step_entries_are_named_after_their_module() {
    assert_eq!(
        step_entry!(math::times_two).name,
        "step//registration::math//times_two"
    );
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
fn duplicate_names_are_refused() {
    let runners = Runners::new().step(&FIRST).step(&FIRST);
    assert!(Worker::with_runners(TestWorld::new(), runners).is_ok());
    let runners = Runners::new().step(&FIRST).step(&SECOND);
    let error = Worker::with_runners(TestWorld::new(), runners)
        .err()
        .unwrap();
    assert!(error.to_string().contains("step//shared//name"), "{error}");
}
