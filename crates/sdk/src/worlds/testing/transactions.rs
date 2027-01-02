//! The transaction conformance cases: what the SDK needs of
//! [`Transactions`] beyond the reads and writes the vectors play.

use std::future::Future;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use serde_json::json;
use workflow_sdk_rs_core::protocol::client::RunsSetAttributesInput;
use workflow_sdk_rs_core::protocol::entities::{AttributeChange, Run};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::rules::{Lookup, Match};
use workflow_sdk_rs_core::protocol::status::Status;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::transactions::{Changes, TransactionsOptions};
use workflow_sdk_rs_core::protocol::world::{
    EventsCreateInput, EventsListInput, RunsGetInput, WorldError,
};
use workflow_sdk_rs_core::rules::errors;

use super::Failures;
use crate::client::ulid;
use crate::worlds::{BoxFuture, Transaction, TransactionError, Transactions, World, worldkit};

/// How long a case may take.
const CASE_TIMEOUT: Duration = Duration::from_secs(20);

/// How long a case lets another write try before it goes on.
const PAUSE: Duration = Duration::from_millis(50);

/// The conflicts a case answers in a row.
const CONFLICTS: u32 = 3;

type Checked<T = ()> = Result<T, String>;

/// Checks that a World's [`Transactions`] save all their changes or none,
/// roll back when dropped and keep other writes' changes, and that its
/// writes are decided again after a conflict. It needs a Tokio runtime whose
/// time is not paused.
pub async fn world_transactions(world: &dyn World) -> Result<(), Failures> {
    let Some(transactions) = world.transactions() else {
        return Err(Failures {
            messages: vec!["the World has no transactions".to_owned()],
        });
    };
    let mut messages = Vec::new();
    macro_rules! cases {
        ($($name:literal => $case:expr,)*) => {
            $(
                let result = bounded($case(Created::new(world, transactions).await)).await;
                if let Err(message) = result {
                    messages.push(format!("{}: {message}", $name));
                }
            )*
        };
    }
    cases! {
        "a write whose transaction can't start is decided again" => |run| conflicts(run, Point::Begin),
        "a write whose read conflicts is decided again" => |run| conflicts(run, Point::Read),
        "a write whose commit conflicts is decided again" => |run| conflicts(run, Point::Commit),
        "a commit that fails saves nothing" => failed_commit,
        "a rolled back transaction saves nothing" => rolled_back,
        "a write cancelled before its commit leaves no transaction open" => cancelled,
        "a run that has not ended has nothing to release" => release,
        "attributes set while a write is decided are kept" => attributes,
    }
    if messages.is_empty() {
        Ok(())
    } else {
        Err(Failures { messages })
    }
}

async fn conflicts(run: Checked<Created<'_>>, at: Point) -> Checked {
    let run = run?;
    let before = AtomicU32::new(0);
    let transactions = Intercepted::new(run.transactions, |point, _| {
        let conflicts = point == at && before.fetch_add(1, Ordering::SeqCst) < CONFLICTS;
        Box::pin(std::future::ready(match conflicts {
            true => Err(TransactionError::Conflict),
            false => Ok(()),
        }))
    });
    run.start(&transactions).await.map_err(failed)?;
    if before.load(Ordering::SeqCst) <= CONFLICTS {
        return Err("the write was not decided again".to_owned());
    }
    run.expect(Status::Running, 2).await
}

async fn failed_commit(run: Checked<Created<'_>>) -> Checked {
    let run = run?;
    let mut changes = run.changes().await?;
    // Its last event is appended twice, which no log can hold.
    let last = changes.events.last().cloned().ok_or("no event to append")?;
    changes.events.push(last);
    let mut transaction = run.transactions.begin().await.map_err(ended)?;
    transaction.read(&[run.lookup()]).await.map_err(ended)?;
    if transaction.commit(changes).await.is_ok() {
        return Err("the commit succeeded".to_owned());
    }
    run.expect(Status::Pending, 1).await?;
    run.start(run.transactions).await.map_err(failed)?;
    run.expect(Status::Running, 2).await
}

async fn rolled_back(run: Checked<Created<'_>>) -> Checked {
    let run = run?;
    let mut transaction = run.transactions.begin().await.map_err(ended)?;
    transaction.read(&[run.lookup()]).await.map_err(ended)?;
    transaction.rollback().await.map_err(ended)?;
    run.expect(Status::Pending, 1).await?;
    run.start(run.transactions).await.map_err(failed)?;
    run.expect(Status::Running, 2).await
}

async fn cancelled(run: Checked<Created<'_>>) -> Checked {
    let run = run?;
    let transactions = Intercepted::new(run.transactions, |point, _| match point {
        Point::Commit => Box::pin(std::future::pending()),
        _ => Box::pin(std::future::ready(Ok(()))),
    });
    let write = run.start(&transactions);
    if tokio::time::timeout(PAUSE, write).await.is_ok() {
        return Err("the write ended before its commit".to_owned());
    }
    run.expect(Status::Pending, 1).await?;
    run.start(run.transactions).await.map_err(failed)?;
    run.expect(Status::Running, 2).await
}

async fn release(run: Checked<Created<'_>>) -> Checked {
    let run = run?;
    let handoffs = worldkit::release_run(run.transactions, run.id.clone())
        .await
        .map_err(failed)?;
    if !handoffs.is_empty() {
        return Err(format!("handed on {handoffs:?}"));
    }
    run.expect(Status::Pending, 1).await
}

async fn attributes(run: Checked<Created<'_>>) -> Checked {
    let run = run?;
    let (reached, decided) = tokio::sync::oneshot::channel();
    let reached = Mutex::new(Some(reached));
    // The first commit waits for the other write to have tried.
    let transactions = Intercepted::new(run.transactions, |point, _| {
        let first = match point {
            Point::Commit => reached.lock().unwrap().take(),
            _ => None,
        };
        Box::pin(async move {
            if let Some(first) = first {
                let _ = first.send(());
                tokio::time::sleep(PAUSE).await;
            }
            Ok(())
        })
    });
    let set = async {
        let _ = decided.await;
        let input = RunsSetAttributesInput {
            run_id: run.id.clone(),
            changes: vec![AttributeChange {
                key: "plan".to_owned(),
                value: Some("pro".to_owned()),
            }],
            allow_reserved_attributes: false,
        };
        run.world.runs().set_attributes(input).await
    };
    let (started, set) = tokio::join!(run.start(&transactions), set);
    started.map_err(failed)?;
    set.map_err(failed)?;
    run.expect(Status::Running, 2).await?;
    match run.read().await?.attributes.get("plan") {
        Some(plan) if plan == "pro" => Ok(()),
        plan => Err(format!("the run's attribute is {plan:?}")),
    }
}

/// The run a case creates.
struct Created<'a> {
    world: &'a dyn World,
    transactions: &'a dyn Transactions,
    id: RunId,
}

impl<'a> Created<'a> {
    async fn new(world: &'a dyn World, transactions: &'a dyn Transactions) -> Checked<Self> {
        let run = Created {
            world,
            transactions,
            id: RunId(format!("wrun_{}", ulid())),
        };
        let input = run.event(json!({
            "eventType": "run_created",
            "specVersion": 9,
            "data": { "deploymentId": "dpl_1", "workflowName": "w", "input": "ZGV2bFtbMV0sMTAwXQ==" },
        }));
        world.events().create(input).await.map_err(failed)?;
        Ok(run)
    }

    fn event(&self, event: serde_json::Value) -> EventsCreateInput {
        serde_json::from_value(json!({ "runId": self.id, "event": event }))
            .expect("the input of events.create")
    }

    fn lookup(&self) -> Lookup {
        Lookup::Run {
            run_id: self.id.clone(),
        }
    }

    /// Starts the run in a transaction of `transactions`.
    async fn start(&self, transactions: &dyn Transactions) -> Result<(), WorldError> {
        let input = self.event(json!({ "eventType": "run_started", "specVersion": 9 }));
        worldkit::events_create(transactions, input)
            .await
            .map(|_| ())
    }

    /// The changes that start the run, which are not committed.
    async fn changes(&self) -> Checked<Changes> {
        let taken = Mutex::new(None);
        let transactions = Intercepted::new(self.transactions, |point, changes| {
            if point == Point::Commit {
                *taken.lock().unwrap() = changes.cloned();
                let stop = errors::internal("not committed".to_owned());
                return Box::pin(std::future::ready(Err(stop.into())));
            }
            Box::pin(std::future::ready(Ok(())))
        });
        let _ = self.start(&transactions).await;
        taken
            .into_inner()
            .unwrap()
            .ok_or_else(|| "the write committed nothing".to_owned())
    }

    async fn read(&self) -> Checked<Run> {
        let input = RunsGetInput {
            run_id: self.id.clone(),
            ..Default::default()
        };
        self.world.runs().get(input).await.map_err(failed)
    }

    /// Checks the run's status and how many events its log holds.
    async fn expect(&self, status: Status, events: usize) -> Checked {
        let run = self.read().await?;
        let input = EventsListInput {
            run_id: self.id.clone(),
            ..Default::default()
        };
        let log = self.world.events().list(input).await.map_err(failed)?;
        if run.status == status && log.data.len() == events {
            return Ok(());
        }
        Err(format!(
            "the run is {:?} with {} events, want {status:?} with {events}",
            run.status,
            log.data.len()
        ))
    }
}

fn failed(error: WorldError) -> String {
    error.message
}

fn ended(error: TransactionError) -> String {
    match error {
        TransactionError::Conflict => "a conflict".to_owned(),
        TransactionError::World(error) => error.message,
    }
}

async fn bounded(case: impl Future<Output = Checked>) -> Checked {
    tokio::time::timeout(CASE_TIMEOUT, case)
        .await
        .unwrap_or_else(|_| Err(format!("did not end in {CASE_TIMEOUT:?}")))
}

/// What a transaction is about to do.
#[derive(Clone, Copy, PartialEq)]
enum Point {
    Begin,
    Read,
    Commit,
}

/// A World's transactions, with `before` run ahead of each of their calls. A
/// call it fails isn't made.
struct Intercepted<'a, F> {
    transactions: &'a dyn Transactions,
    before: F,
}

impl<'a, F> Intercepted<'a, F>
where
    F: Fn(Point, Option<&Changes>) -> BoxFuture<'static, Result<(), TransactionError>>
        + Send
        + Sync,
{
    fn new(transactions: &'a dyn Transactions, before: F) -> Self {
        Intercepted {
            transactions,
            before,
        }
    }
}

impl<F> Transactions for Intercepted<'_, F>
where
    F: Fn(Point, Option<&Changes>) -> BoxFuture<'static, Result<(), TransactionError>>
        + Send
        + Sync,
{
    fn options(&self) -> TransactionsOptions {
        self.transactions.options()
    }

    fn now(&self) -> Timestamp {
        self.transactions.now()
    }

    fn begin(&self) -> BoxFuture<'_, Result<Box<dyn Transaction + '_>, TransactionError>> {
        Box::pin(async move {
            (self.before)(Point::Begin, None).await?;
            let transaction = InterceptedTransaction {
                transaction: self.transactions.begin().await?,
                before: &self.before,
            };
            Ok(Box::new(transaction) as Box<dyn Transaction>)
        })
    }
}

struct InterceptedTransaction<'a, F> {
    transaction: Box<dyn Transaction + 'a>,
    before: &'a F,
}

impl<F> Transaction for InterceptedTransaction<'_, F>
where
    F: Fn(Point, Option<&Changes>) -> BoxFuture<'static, Result<(), TransactionError>>
        + Send
        + Sync,
{
    fn read<'a>(
        &'a mut self,
        lookups: &'a [Lookup],
    ) -> BoxFuture<'a, Result<Vec<Match>, TransactionError>> {
        Box::pin(async move {
            (self.before)(Point::Read, None).await?;
            self.transaction.read(lookups).await
        })
    }

    fn commit<'a>(self: Box<Self>, changes: Changes) -> BoxFuture<'a, Result<(), TransactionError>>
    where
        Self: 'a,
    {
        Box::pin(async move {
            (self.before)(Point::Commit, Some(&changes)).await?;
            self.transaction.commit(changes).await
        })
    }

    fn rollback<'a>(self: Box<Self>) -> BoxFuture<'a, Result<(), TransactionError>>
    where
        Self: 'a,
    {
        self.transaction.rollback()
    }
}
