//! The World's queries: single statements on its pool, and transactions whose
//! statements go to the server together.

use std::fmt;
use std::pin::Pin;

use deadpool_postgres::{Client, Pool, PoolError};
use futures_util::StreamExt;
use futures_util::stream::FuturesOrdered;
use graphile_worker::{
    BoxFuture, DatabaseDriver, DbCell, DbError, DbExecutor, DbParams, DbRow, DbTransaction,
    DbValue, NotificationStream, TransactionDriver,
};
use tokio_postgres::Row;
use tokio_postgres::types::{ToSql, Type};

use super::statement::{Arg, Sql, Statement};

/// Runs statements on the World's pool, each with its values bound. A
/// statement is prepared once on each connection. Without prepared
/// statements it is sent as one request that leaves nothing on its
/// connection, for a transaction-mode pooler that hands each request to a
/// different one.
#[derive(Clone)]
pub(super) struct Queries {
    pool: Pool,
    prepared_statements: bool,
}

impl Queries {
    pub(super) fn new(pool: Pool, prepared_statements: bool) -> Self {
        Queries {
            pool,
            prepared_statements,
        }
    }

    /// The pool the queries run on.
    pub(super) fn pool(&self) -> &Pool {
        &self.pool
    }

    async fn connection(&self) -> Result<Connection, DatabaseError> {
        Ok(Connection {
            client: self.pool.get().await?,
            prepared_statements: self.prepared_statements,
        })
    }

    /// Opens a connection, unless one is idle.
    pub(super) async fn ping(&self) -> Result<(), DatabaseError> {
        self.connection().await.map(|_| ())
    }

    /// Begins a transaction with the first statements it runs.
    pub(super) async fn begin(&self) -> Result<Transaction, DatabaseError> {
        Ok(Transaction {
            connection: Some(self.connection().await?),
            open: false,
        })
    }

    /// Runs a statement and returns its rows.
    pub(super) async fn fetch_all(&self, statement: Statement) -> Result<Vec<Row>, DatabaseError> {
        let result = self.connection().await?.query(&statement).await;
        let result = result.map_err(DatabaseError::from);
        if result.as_ref().is_err_and(DatabaseError::is_stale_plan) {
            self.pool.manager().statement_caches.clear();
            return Ok(self.connection().await?.query(&statement).await?);
        }
        result
    }

    /// Runs a statement and returns its first row, if it has any.
    pub(super) async fn fetch_optional(
        &self,
        statement: Statement,
    ) -> Result<Option<Row>, DatabaseError> {
        Ok(self.fetch_all(statement).await?.into_iter().next())
    }

    /// Runs a statement and returns its first row.
    pub(super) async fn fetch_one(&self, statement: Statement) -> Result<Row, DatabaseError> {
        self.fetch_optional(statement)
            .await?
            .ok_or(DatabaseError::NoRow)
    }

    /// Runs the one statement of `sql` and returns its rows.
    pub(super) async fn fetch(&self, sql: Sql) -> Result<Vec<Row>, DatabaseError> {
        match sql.into_statements().pop() {
            Some(statement) => self.fetch_all(statement).await,
            None => Ok(Vec::new()),
        }
    }
}

/// A connection of the pool.
struct Connection {
    client: Client,
    prepared_statements: bool,
}

impl Connection {
    /// Prepares a statement, unless it is prepared already or none are.
    async fn prepare(&self, statement: &Statement) -> Result<(), tokio_postgres::Error> {
        if self.prepared_statements {
            self.client.prepare_cached(&statement.text).await?;
        }
        Ok(())
    }

    async fn query(&self, statement: &Statement) -> Result<Vec<Row>, tokio_postgres::Error> {
        if self.prepared_statements {
            let prepared = self.client.prepare_cached(&statement.text).await?;
            self.client.query(&prepared, &values(statement)).await
        } else {
            self.client
                .query_typed(&statement.text, &untyped_values(statement))
                .await
        }
    }

    /// Runs a statement and returns how many rows it affected.
    async fn execute(&self, statement: &Statement) -> Result<u64, tokio_postgres::Error> {
        if self.prepared_statements {
            let prepared = self.client.prepare_cached(&statement.text).await?;
            self.client.execute(&prepared, &values(statement)).await
        } else {
            self.client
                .execute_typed(&statement.text, &untyped_values(statement))
                .await
        }
    }
}

fn values(statement: &Statement) -> Vec<&(dyn ToSql + Sync)> {
    statement
        .args
        .iter()
        .map(|arg| arg as &(dyn ToSql + Sync))
        .collect()
}

/// A statement's values, whose types the server infers.
fn untyped_values(statement: &Statement) -> Vec<(&(dyn ToSql + Sync), Type)> {
    values(statement)
        .into_iter()
        .map(|value| (value, Type::UNKNOWN))
        .collect()
}

/// A transaction on one connection. One that is dropped before it ends, as
/// when its call is cancelled, closes its connection.
pub(super) struct Transaction {
    /// The connection, until the transaction is dropped.
    connection: Option<Connection>,
    /// Whether the transaction may be open on the server.
    open: bool,
}

/// A statement's answer on its way.
type Pending<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<Row>, tokio_postgres::Error>> + Send + 'a>>;

impl Transaction {
    /// Runs statements in one round trip, beginning the transaction first,
    /// and returns the rows of each.
    pub(super) async fn run(&mut self, sql: Sql) -> Result<Vec<Vec<Row>>, DatabaseError> {
        self.send(&sql.into_statements(), false).await
    }

    /// Runs a statement and returns its rows.
    pub(super) async fn fetch_all(
        &mut self,
        statement: Statement,
    ) -> Result<Vec<Row>, DatabaseError> {
        let rows = self.send(&[statement], false).await?;
        Ok(rows.into_iter().flatten().collect())
    }

    /// Runs a statement and returns its first row, if it has any.
    pub(super) async fn fetch_optional(
        &mut self,
        statement: Statement,
    ) -> Result<Option<Row>, DatabaseError> {
        Ok(self.fetch_all(statement).await?.into_iter().next())
    }

    /// Runs a script of statements without values.
    pub(super) async fn execute_script(&mut self, sql: &str) -> Result<(), DatabaseError> {
        self.send(&[], false).await?;
        let Some(connection) = &self.connection else {
            return Err(DatabaseError::NoRow);
        };
        Ok(connection.client.batch_execute(sql).await?)
    }

    /// Runs statements and commits, in one round trip.
    pub(super) async fn commit(mut self, sql: Sql) -> Result<(), DatabaseError> {
        let result = self.send(&sql.into_statements(), true).await;
        if result.is_err() {
            self.abort().await;
        }
        result.map(|_| ())
    }

    /// Ends the transaction without committing it. A connection that can't
    /// roll back is closed.
    pub(super) async fn abort(mut self) {
        if self.open
            && let Some(connection) = &self.connection
        {
            let rollback = connection.client.batch_execute("ROLLBACK").await;
            self.open = rollback.is_err();
        }
    }

    /// Sends the statements, and the `BEGIN` and `COMMIT` around them, without
    /// waiting for an answer in between. One that fails fails those after it,
    /// and the `COMMIT` then rolls back.
    async fn send(
        &mut self,
        statements: &[Statement],
        commit: bool,
    ) -> Result<Vec<Vec<Row>>, DatabaseError> {
        let Some(connection) = &self.connection else {
            return Err(DatabaseError::NoRow);
        };
        // A statement's first use on a connection waits for its parameters'
        // types, which would hold back the ones after it.
        for statement in statements {
            connection.prepare(statement).await?;
        }
        let control = |sql: &'static str| -> Pending<'_> {
            Box::pin(async move {
                connection.client.batch_execute(sql).await?;
                Ok(Vec::new())
            })
        };
        let begin = !self.open;
        self.open = true;
        let mut pending = FuturesOrdered::new();
        if begin {
            pending.push_back(control("BEGIN ISOLATION LEVEL READ COMMITTED"));
        }
        for statement in statements {
            pending.push_back(Box::pin(connection.query(statement)));
        }
        if commit {
            pending.push_back(control("COMMIT"));
        }
        let mut answers = Vec::with_capacity(pending.len());
        while let Some(answer) = pending.next().await {
            answers.push(answer);
        }
        if commit && matches!(answers.last(), Some(Ok(_))) {
            self.open = false;
        }
        let rows = answers.into_iter().collect::<Result<Vec<_>, _>>();
        let mut rows = rows.map_err(|error| {
            let error = DatabaseError::from(error);
            if error.is_stale_plan() {
                connection.client.statement_cache.clear();
            }
            error
        })?;
        if begin {
            rows.remove(0);
        }
        rows.truncate(statements.len());
        Ok(rows)
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if self.open
            && let Some(connection) = self.connection.take()
        {
            // Taken out of its pool, the connection closes.
            drop(Client::take(connection.client));
        }
    }
}

/// A failure of the database.
#[derive(Debug)]
pub(super) enum DatabaseError {
    /// The server refused a statement, or its connection failed.
    Query(tokio_postgres::Error),
    /// The pool gave no connection.
    Pool(PoolError),
    /// A query that has a row returned none.
    NoRow,
}

impl DatabaseError {
    /// What the server answered, when it refused the statement.
    pub(super) fn server(&self) -> Option<&tokio_postgres::error::DbError> {
        match self {
            DatabaseError::Query(error) => error.as_db_error(),
            _ => None,
        }
    }

    /// Whether the statement was prepared before a column it reads changed
    /// its type, as a migration may change one. Prepared again, it runs.
    pub(super) fn is_stale_plan(&self) -> bool {
        self.server()
            .is_some_and(|error| error.routine() == Some("RevalidateCachedQuery"))
    }
}

impl From<tokio_postgres::Error> for DatabaseError {
    fn from(error: tokio_postgres::Error) -> Self {
        DatabaseError::Query(error)
    }
}

impl From<PoolError> for DatabaseError {
    fn from(error: PoolError) -> Self {
        DatabaseError::Pool(error)
    }
}

impl fmt::Display for DatabaseError {
    /// The error with its causes, which the driver leaves out of its own text.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(error) = self.server() {
            return write!(f, "{error}");
        }
        let error: &dyn std::error::Error = match self {
            DatabaseError::Query(error) | DatabaseError::Pool(PoolError::Backend(error)) => error,
            DatabaseError::Pool(error) => error,
            DatabaseError::NoRow => return f.write_str("a query returned no row"),
        };
        write!(f, "{error}")?;
        let mut source = error.source();
        while let Some(cause) = source {
            write!(f, ": {cause}")?;
            source = cause.source();
        }
        Ok(())
    }
}

impl std::error::Error for DatabaseError {}

impl From<DatabaseError> for DbError {
    fn from(error: DatabaseError) -> Self {
        match error {
            DatabaseError::Query(error) => error.into(),
            DatabaseError::Pool(error) => error.into(),
            DatabaseError::NoRow => DbError::new(error.to_string()),
        }
    }
}

/// Graphile Worker's own queries run as the World's do.
impl DbExecutor for Queries {
    fn execute<'a>(
        &'a self,
        sql: &'a str,
        params: DbParams,
    ) -> BoxFuture<'a, Result<u64, DbError>> {
        Box::pin(async move {
            let connection = self.connection().await?;
            Ok(connection.execute(&graphile_statement(sql, params)).await?)
        })
    }

    fn fetch_all<'a>(
        &'a self,
        sql: &'a str,
        params: DbParams,
    ) -> BoxFuture<'a, Result<Vec<DbRow>, DbError>> {
        Box::pin(async move {
            let rows = self.connection().await?;
            let rows = rows.query(&graphile_statement(sql, params)).await?;
            rows.iter().map(graphile_row).collect()
        })
    }
}

impl fmt::Debug for Queries {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Queries").finish_non_exhaustive()
    }
}

/// What Graphile Worker's migrations run on.
impl DatabaseDriver for Queries {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn begin<'a>(&'a self) -> BoxFuture<'a, Result<DbTransaction, DbError>> {
        Box::pin(async move {
            let mut transaction = Queries::begin(self).await?;
            transaction.send(&[], false).await?;
            Ok(DbTransaction::new(Box::new(transaction)))
        })
    }

    /// The World listens by itself.
    fn listen<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<NotificationStream>, DbError>> {
        Box::pin(std::future::ready(Ok(None)))
    }
}

impl DbExecutor for Transaction {
    fn execute<'a>(
        &'a self,
        sql: &'a str,
        params: DbParams,
    ) -> BoxFuture<'a, Result<u64, DbError>> {
        Box::pin(async move {
            let connection = self.connection.as_ref().ok_or(DatabaseError::NoRow)?;
            Ok(connection.execute(&graphile_statement(sql, params)).await?)
        })
    }

    fn fetch_all<'a>(
        &'a self,
        sql: &'a str,
        params: DbParams,
    ) -> BoxFuture<'a, Result<Vec<DbRow>, DbError>> {
        Box::pin(async move {
            let connection = self.connection.as_ref().ok_or(DatabaseError::NoRow)?;
            let rows = connection.query(&graphile_statement(sql, params)).await?;
            rows.iter().map(graphile_row).collect()
        })
    }
}

impl TransactionDriver for Transaction {
    fn commit(mut self: Box<Self>) -> BoxFuture<'static, Result<(), DbError>> {
        Box::pin(async move {
            self.send(&[], true).await?;
            Ok(())
        })
    }
}

/// A statement of Graphile Worker's.
fn graphile_statement(sql: &str, params: DbParams) -> Statement {
    let args = params.values().iter().map(|value| match value.clone() {
        DbValue::Bool(value) => Arg::Bool(Some(value)),
        DbValue::BoolOpt(value) => Arg::Bool(value),
        DbValue::I16(value) => Arg::Int(Some(value.into())),
        DbValue::I16Opt(value) => Arg::Int(value.map(i64::from)),
        DbValue::I32(value) => Arg::Int(Some(value.into())),
        DbValue::I32Opt(value) => Arg::Int(value.map(i64::from)),
        DbValue::I64(value) => Arg::Int(Some(value)),
        DbValue::I64Opt(value) => Arg::Int(value),
        DbValue::Json(value) => Arg::Json(Some(value.to_string())),
        DbValue::JsonOpt(value) => Arg::Json(value.map(|value| value.to_string())),
        DbValue::Text(value) => Arg::Text(Some(value)),
        DbValue::TextOpt(value) => Arg::Text(value),
        DbValue::TextArray(value) => Arg::Texts(Some(value)),
        DbValue::TextArrayOpt(value) => Arg::Texts(value),
        DbValue::I32Array(value) => Arg::Ints(value.into_iter().map(i64::from).collect()),
        DbValue::I64Array(value) => Arg::Ints(value),
        DbValue::TimestampTz(value) => value.into(),
        DbValue::TimestampTzOpt(value) => value.into(),
    });
    Statement {
        text: sql.to_owned(),
        args: args.collect(),
    }
}

/// A row as Graphile Worker reads it.
fn graphile_row(row: &Row) -> Result<DbRow, DbError> {
    let mut cells = std::collections::HashMap::with_capacity(row.len());
    for (index, column) in row.columns().iter().enumerate() {
        let cell = match *column.type_() {
            Type::BOOL => row.try_get::<_, Option<_>>(index)?.map(DbCell::Bool),
            Type::INT2 => row.try_get::<_, Option<_>>(index)?.map(DbCell::I16),
            Type::INT4 => row.try_get::<_, Option<_>>(index)?.map(DbCell::I32),
            Type::INT8 => row.try_get::<_, Option<_>>(index)?.map(DbCell::I64),
            Type::JSON | Type::JSONB => row.try_get::<_, Option<_>>(index)?.map(DbCell::Json),
            Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => {
                row.try_get::<_, Option<_>>(index)?.map(DbCell::Text)
            }
            Type::TIMESTAMPTZ => row.try_get::<_, Option<_>>(index)?.map(DbCell::TimestampTz),
            ref ty => {
                return Err(DbError::new(format!(
                    "column `{}` has the unsupported type `{ty}`",
                    column.name()
                )));
            }
        };
        cells.insert(column.name().to_owned(), cell.unwrap_or(DbCell::Null));
    }
    Ok(DbRow::new(cells))
}

#[cfg(test)]
#[path = "queries_tests.rs"]
mod tests;
