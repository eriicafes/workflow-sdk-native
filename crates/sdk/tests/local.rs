//! Workflows run on the Local World and survive reopening its data
//! directory.

#![cfg(not(feature = "client"))]

use std::path::PathBuf;
use std::time::Duration;

use workflow::local::LocalWorld;
use workflow::world::{BoxFuture, Executor, QueueHandlerResult, QueueMeta, QueuePayload, Runtime};
use workflow::{Client, RunStatus, Runners, step, workflow};

#[step]
async fn shout(text: String) -> String {
    text.to_uppercase()
}

#[workflow]
async fn greet(name: String) -> String {
    let loud = shout(format!("hello {name}")).await;
    workflow::sleep(Duration::from_millis(50)).await;
    format!("{loud}!")
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_are_stored_in_the_data_directory() {
    let dir = data_dir("stored");
    let world = LocalWorld::open(&dir, Runners::linked()).unwrap();
    let client = Client::new(world.clone());
    let run = client.start(greet, "ada".to_owned()).await.unwrap();
    assert_eq!(run.result().await.unwrap(), "HELLO ADA!");
    world.close();
    drop((client, world));

    let reopened = LocalWorld::open(&dir, Runners::new()).unwrap();
    let run = Client::new(reopened).run::<String>(run.id());
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    assert_eq!(run.result().await.unwrap(), "HELLO ADA!");

    let db = rusqlite::Connection::open(dir.join("world.db")).unwrap();
    let (status, doc): (String, String) = db
        .query_row(
            "SELECT status, doc FROM runs WHERE run_id = ?",
            [run.id()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(status, "completed");
    assert!(
        doc.contains(r#""createdAt":{"__type":"Date","value":""#),
        "{doc}"
    );
    let steps: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM steps WHERE run_id = ?",
            [run.id()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(steps, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn reopening_queues_runs_that_have_not_ended() {
    let dir = data_dir("recovered");
    let world = LocalWorld::open(&dir, Idle).unwrap();
    let run = Client::new(world.clone())
        .start(greet, "bo".to_owned())
        .await
        .unwrap();
    world.close();
    drop(world);

    let world = LocalWorld::open(&dir, Runners::linked()).unwrap();
    let run = Client::new(world.clone()).run::<String>(run.id());
    assert_eq!(run.result().await.unwrap(), "HELLO BO!");
    world.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn client_calls_read_the_data_directory() {
    use workflow::world::{ClientCall, ClientResult, World};
    use workflow_native_core::protocol::client::{RunsListInput, StreamsGetChunksInput};
    use workflow_native_core::protocol::ids::RunId;
    use workflow_native_core::protocol::world::WorldCall;

    let dir = data_dir("client");
    let world = LocalWorld::open(&dir, Runners::linked()).unwrap();
    let run = Client::new(world.clone())
        .start(greet, "cy".to_owned())
        .await
        .unwrap();
    run.result().await.unwrap();
    let listed = world
        .client_call(ClientCall::RunsList(RunsListInput::default()))
        .await
        .unwrap();
    let ClientResult::Runs(page) = listed else {
        panic!("expected runs, got {listed:?}");
    };
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].run_id.as_str(), run.id());
    assert!(world.features().analytics);

    // A read that waits sees a chunk written while it waits.
    let read = StreamsGetChunksInput {
        run_id: RunId(run.id().to_owned()),
        name: "out".into(),
        wait: Some(workflow_native_core::protocol::time::Millis(5_000)),
        ..Default::default()
    };
    let waiting = tokio::spawn({
        let world = world.clone();
        async move { world.client_call(ClientCall::StreamsGetChunks(read)).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    world
        .call(WorldCall::StreamsWrite {
            run_id: RunId(run.id().to_owned()),
            name: "out".into(),
            chunks: vec![b"hi".to_vec().into()],
        })
        .await
        .unwrap();
    let ClientResult::StreamChunks(page) = waiting.await.unwrap().unwrap() else {
        panic!("expected chunks");
    };
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].data.0, b"hi");
    world.close();
}

fn data_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "workflow-sdk-rs-local-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Executes no delivery, leaving the World's messages queued.
struct Idle;

impl Executor for Idle {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        _: QueuePayload,
        _: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        Box::pin(std::future::pending())
    }
}
