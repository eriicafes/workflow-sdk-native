//! The database the World stores runs in, and why a use of it failed.

use tokio_postgres::Row;
use workflow_sdk_rs_core::rules::errors;
use workflow_sdk_rs_protocol::rules::TransactionsLimits;
use workflow_sdk_rs_protocol::world::WorldError;

use super::queries::{DatabaseError, Queries};
use super::statement::Sql;
use crate::clock::Clock;

/// The database the World stores runs in.
#[derive(Clone)]
pub(super) struct Db {
    pub(super) queries: Queries,
    /// The World's schema.
    pub(super) schema: String,
    /// The scope of rate limit and lock keys: world-postgres's base job
    /// prefix, which runs record as their `app_prefix`.
    pub(super) scope: String,
    /// The effective job prefix runs record as their `job_prefix`: the
    /// base prefix, and the deployment's ID when the World has one.
    pub(super) job_prefix: String,
    pub(super) limits: TransactionsLimits,
    /// The time writes are decided by.
    pub(super) clock: Clock,
}

/// A failure of the database, or a refusal that ends a call.
pub(super) enum Fail {
    Db(DatabaseError),
    Refuse(Box<WorldError>),
    /// A row that doesn't read, or that is missing.
    Data(String),
}

impl From<DatabaseError> for Fail {
    fn from(error: DatabaseError) -> Self {
        // The World rules take an `attr_set` from a step or another writer
        // whatever its correlation ID; the index refuses a repeated one.
        if let Some(refused) = error.server()
            && refused.constraint() == Some("workflow_events_entity_creation_unique")
        {
            return Fail::Refuse(Box::new(errors::entity_conflict(
                refused.message().to_owned(),
            )));
        }
        Fail::Db(error)
    }
}

impl From<String> for Fail {
    fn from(error: String) -> Self {
        Fail::Data(error)
    }
}

impl Fail {
    /// Whether a new attempt may succeed.
    pub(super) fn retryable(&self) -> bool {
        let Fail::Db(error) = self else {
            return false;
        };
        if error.is_stale_plan() {
            return true;
        }
        let code = error.server().map(|error| error.code().code());
        matches!(code, Some("40P01" | "40001" | "23505"))
    }

    /// The error a World call answers.
    pub(super) fn into_world(self) -> WorldError {
        match self {
            Fail::Refuse(error) => *error,
            Fail::Db(error) => errors::internal(error.to_string()),
            Fail::Data(error) => errors::internal(error),
        }
    }
}

impl Db {
    /// No statements, for the World's schema.
    pub(super) fn sql(&self) -> Sql {
        Sql::new(&self.schema)
    }

    /// Runs the one statement of `sql` and returns its rows.
    pub(super) async fn fetch(&self, sql: Sql) -> Result<Vec<Row>, Fail> {
        Ok(self.queries.fetch(sql).await?)
    }

    /// The key of an advisory lock.
    pub(super) fn lock_key(&self, kind: char, key: &str) -> String {
        format!("{}:{kind}:{key}", self.schema)
    }
}
