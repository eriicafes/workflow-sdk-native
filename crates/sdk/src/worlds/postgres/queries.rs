//! The queries with bound values the World runs on its pool.

use graphile_worker::{BoxFuture, Database, DbError, DbExecutor, DbParams, DbRow, DbTransaction};
use sqlx::postgres::{PgArguments, PgRow};
use sqlx::{PgPool, Postgres, Transaction};

type Query<'q> = sqlx::query::Query<'q, Postgres, PgArguments>;

/// Runs queries with bound values on the World's pool. SQLx sends such a
/// query as two requests, one that prepares its statement and one that runs
/// it. A transaction-mode pooler may hand each to a different connection, and
/// one that doesn't support named prepared statements then loses the
/// statement, so without them each query runs in a transaction, which keeps
/// its connection. SQL text without bound values is one request, and needs
/// none of this.
#[derive(Clone)]
pub(super) struct Queries {
    pool: PgPool,
    prepared_statements: bool,
}

impl Queries {
    pub(super) fn new(pool: PgPool, prepared_statements: bool) -> Self {
        Queries {
            pool,
            prepared_statements,
        }
    }

    pub(super) async fn begin(&self) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
        self.pool.begin().await
    }

    pub(super) async fn fetch_all(&self, query: Query<'_>) -> Result<Vec<PgRow>, sqlx::Error> {
        if self.prepared_statements {
            return query.fetch_all(&self.pool).await;
        }
        let mut tx = self.begin().await?;
        let rows = query.fetch_all(&mut *tx).await?;
        tx.commit().await?;
        Ok(rows)
    }

    pub(super) async fn fetch_optional(
        &self,
        query: Query<'_>,
    ) -> Result<Option<PgRow>, sqlx::Error> {
        Ok(self.fetch_all(query).await?.into_iter().next())
    }

    pub(super) async fn fetch_one(&self, query: Query<'_>) -> Result<PgRow, sqlx::Error> {
        self.fetch_optional(query)
            .await?
            .ok_or(sqlx::Error::RowNotFound)
    }

    /// What one of Graphile Worker's own queries runs on, committed after it.
    pub(super) async fn graphile(&self) -> Result<GraphileQueries, DbError> {
        let database = Database::from(self.pool.clone());
        Ok(if self.prepared_statements {
            GraphileQueries::Pool(database)
        } else {
            GraphileQueries::Transaction(database.begin().await?)
        })
    }
}

/// See [`Queries::graphile`].
pub(super) enum GraphileQueries {
    Pool(Database),
    Transaction(DbTransaction),
}

impl GraphileQueries {
    pub(super) async fn commit(self) -> Result<(), DbError> {
        match self {
            GraphileQueries::Pool(_) => Ok(()),
            GraphileQueries::Transaction(tx) => tx.commit().await,
        }
    }
}

impl DbExecutor for GraphileQueries {
    fn execute<'a>(
        &'a self,
        sql: &'a str,
        params: DbParams,
    ) -> BoxFuture<'a, Result<u64, DbError>> {
        match self {
            GraphileQueries::Pool(database) => database.execute(sql, params),
            GraphileQueries::Transaction(tx) => tx.execute(sql, params),
        }
    }

    fn fetch_all<'a>(
        &'a self,
        sql: &'a str,
        params: DbParams,
    ) -> BoxFuture<'a, Result<Vec<DbRow>, DbError>> {
        match self {
            GraphileQueries::Pool(database) => database.fetch_all(sql, params),
            GraphileQueries::Transaction(tx) => tx.fetch_all(sql, params),
        }
    }
}

#[cfg(test)]
#[path = "queries_tests.rs"]
mod tests;
