//! What the storage tests share. They run on the database `DATABASE_URL`
//! names, each in a schema of its own, and are skipped when it names none.

use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use workflow_sdk_rs_protocol::client::{ClientCall, ClientResult};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{WorldCall, WorldError, WorldResult};

use crate::clock::Clock;
use crate::worlds::dispatch::{storage_call, storage_client_call};
use crate::worlds::postgres::Config;
use crate::worlds::postgres::config::Settings;
use crate::worlds::postgres::connection::Connector;
use crate::worlds::postgres::schema::qualify;
use crate::worlds::postgres::statement::statement;
use crate::worlds::postgres::world::Storage;

/// A [`Storage`] whose calls are each decided at the time they name.
#[derive(Clone)]
pub(super) struct TestStorage {
    storage: Storage,
    millis: Arc<AtomicU64>,
}

impl TestStorage {
    pub(super) async fn call(
        &self,
        now: Timestamp,
        call: WorldCall,
    ) -> Result<WorldResult, WorldError> {
        self.set(now);
        match call {
            WorldCall::RunsGetEncryptionKey(input) => {
                let key = self.storage.run_key(input).await?;
                Ok(WorldResult::EncryptionKey(key))
            }
            call => storage_call(&self.storage, call).await,
        }
    }

    pub(super) async fn client_call(
        &self,
        now: Timestamp,
        call: ClientCall,
    ) -> Result<ClientResult, WorldError> {
        self.set(now);
        storage_client_call(&self.storage, Some(&self.storage), call).await
    }

    /// One pass of the retention sweep, which wakes no run.
    pub(super) async fn sweep(&self, now: Timestamp) -> Result<(), String> {
        self.set(now);
        self.storage.sweep(None).await
    }

    fn set(&self, now: Timestamp) {
        self.millis.store(now.0 as u64, Ordering::SeqCst);
    }
}

impl Deref for TestStorage {
    type Target = Storage;

    fn deref(&self) -> &Storage {
        &self.storage
    }
}

/// The database the tests run on, when `DATABASE_URL` names one.
pub(super) fn database_url() -> Option<String> {
    std::env::var("DATABASE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
}

/// A connection to the database, outside of a World's pool.
pub(super) async fn connect(url: &str) -> tokio_postgres::Client {
    let (client, connection) = Connector::new(url).unwrap().connect().await.unwrap();
    tokio::spawn(connection);
    client
}

/// A schema no other test uses.
pub(super) fn schema(name: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "wtest_{}_{}_{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// Storage in a new schema, with `config`'s other settings.
pub(super) async fn open(url: &str, name: &str, config: Config) -> TestStorage {
    let millis = Arc::new(AtomicU64::new(0));
    let time = millis.clone();
    let config = Config {
        connection_string: Some(url.to_owned()),
        max_pool_size: Some(4),
        schema: Some(schema(name)),
        clock: Clock::from_fn(move || {
            SystemTime::UNIX_EPOCH + Duration::from_millis(time.load(Ordering::SeqCst))
        }),
        // The vectors' runs are single-orchestrator runs.
        ..config
    };
    let storage = Storage::connect(&Settings::new(config).unwrap())
        .await
        .unwrap();
    TestStorage { storage, millis }
}

/// Drops the storage's schema and closes its pool.
pub(super) async fn drop_storage(storage: TestStorage) {
    let sql = format!(
        "DROP SCHEMA IF EXISTS {} CASCADE",
        crate::worlds::postgres::schema::ident(&storage.db.schema)
    );
    let pool = storage.db.queries.pool();
    let _ = pool.get().await.unwrap().batch_execute(&sql).await;
    pool.close();
}

/// Runs SQL that names the World's schema as `workflow.`.
pub(super) async fn execute(world: &TestStorage, sql: &str) {
    let connection = world.db.queries.pool().get().await.unwrap();
    connection
        .batch_execute(&qualify(sql, &world.db.schema))
        .await
        .unwrap_or_else(|error| panic!("{error}: {sql}"));
}

/// The text column a query reads, in SQL that names the World's schema as
/// `workflow.`.
pub(super) async fn texts(world: &TestStorage, sql: &str) -> Vec<String> {
    let sql = qualify(sql, &world.db.schema);
    world
        .db
        .queries
        .fetch_all(statement(sql))
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}
