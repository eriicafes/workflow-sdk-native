//! Workflows run on the Local World and survive reopening its data
//! directory.

#![cfg(not(feature = "client"))]

use std::path::PathBuf;
use std::time::Duration;

use workflow::local::LocalWorld;
use workflow::{RunStatus, Worker, step, workflow};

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
    let world = LocalWorld::open(&dir).unwrap();
    let worker = Worker::new(world.clone());
    let client = worker.client();
    let running = tokio::spawn({
        let worker = worker.clone();
        async move { worker.run().await }
    });
    let run = client.start(greet, "ada".to_owned()).await.unwrap();
    assert_eq!(run.result().await.unwrap(), "HELLO ADA!");
    world.close();
    running.await.unwrap();
    drop((worker, client, world));

    let reopened = LocalWorld::open(&dir).unwrap();
    let run = workflow::Client::new(reopened).run::<String>(run.id());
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
    let world = LocalWorld::open(&dir).unwrap();
    let run = workflow::Client::new(world.clone())
        .start(greet, "bo".to_owned())
        .await
        .unwrap();
    world.close();
    drop(world);

    let world = LocalWorld::open(&dir).unwrap();
    let worker = Worker::new(world.clone());
    tokio::spawn({
        let worker = worker.clone();
        async move { worker.run().await }
    });
    let run = worker.client().run::<String>(run.id());
    assert_eq!(run.result().await.unwrap(), "HELLO BO!");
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
