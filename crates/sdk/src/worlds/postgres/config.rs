//! The World's configuration, as world-postgres's `config.ts` resolves it,
//! and the Graphile task names its job prefix and deployment make.

use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use workflow_sdk_rs_core::protocol::SPEC_VERSION_LOCKS;

use super::encryption_keys::{EncryptionKeyEntry, EncryptionKeyFn};
use crate::Error;
use crate::worlds::urls::public_url;
use crate::worlds::{Clock, Executor, env};

/// The connection string used when the environment names none.
pub const DEFAULT_CONNECTION_STRING: &str = "postgres://world:world@localhost:5432/world";

/// The schema the World's tables are in.
pub const DEFAULT_SCHEMA: &str = "workflow";

/// The schema Graphile Worker's tables are in.
pub const DEFAULT_GRAPHILE_SCHEMA: &str = "graphile_worker";

/// The most events a run records, unless configured otherwise.
pub const DEFAULT_MAX_EVENTS: u32 = 25_000;

/// The longest a hook's token is kept past its run, unless
/// configured otherwise.
pub const DEFAULT_HOOK_RETENTION_LIMIT: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// The jobs the worker runs at a time, unless configured otherwise.
pub const DEFAULT_QUEUE_CONCURRENCY: usize = 50;

/// The job prefix when none is configured: the start of every Graphile task
/// name of the World, as world-postgres's `jobPrefix` defaults it.
pub const DEFAULT_JOB_PREFIX: &str = "workflow_";

/// The deployment ID a run records when the World names no deployment, as
/// world-postgres's `getDeploymentId()` reports it. A run recorded with it is
/// unpinned: its jobs are on the unpinned task (`<jobPrefix>flows`).
pub const UNPINNED_DEPLOYMENT_ID: &str = "postgres";

/// The longest effective job prefix whose Graphile names fit, as
/// world-postgres bounds it: Graphile Worker limits task identifiers and
/// queue names to 128 characters, and earlier versions of world-postgres
/// named a run's queue `<prefix>flows:<runId>:executor`.
pub const MAX_JOB_PREFIX_LENGTH: usize =
    128 - "flows:".len() - "wrun_".len() - 26 - ":executor".len();

/// The stale window of a delivery's job lock when none is configured.
pub const DEFAULT_JOB_LOCK_STALE_SECONDS: u64 = 300;

/// How the World connects and runs. A field left `None` reads the variable
/// its documentation names, and otherwise has the default.
#[derive(Clone, Debug, Default)]
pub struct Config {
    /// The database's connection string, or `WORKFLOW_POSTGRES_URL`'s, or
    /// `DATABASE_URL`'s, or [`DEFAULT_CONNECTION_STRING`].
    pub connection_string: Option<String>,
    /// A pool to use instead of connecting with
    /// [`connection_string`](Self::connection_string). The World leaves it
    /// open when it closes.
    pub pool: Option<PgPool>,
    /// The most connections the World's own pool opens, or
    /// `WORKFLOW_POSTGRES_MAX_POOL_SIZE`'s, or 10.
    pub max_pool_size: Option<u32>,
    /// The schema of the World's tables, [`DEFAULT_SCHEMA`] by default.
    pub schema: Option<String>,
    /// The schema of Graphile Worker's tables, or `GRAPHILE_WORKER_SCHEMA`'s,
    /// or [`DEFAULT_GRAPHILE_SCHEMA`].
    pub graphile_schema: Option<String>,
    /// Executes the World's deliveries in this process, such as a
    /// [`Registry`](crate::Registry). `None` posts each to the app's flow
    /// route, under [`base_url`](Self::base_url).
    pub executor: Option<Arc<dyn Executor>>,
    /// The base URL whose flow route, `/.well-known/workflow/v1/flow` under
    /// it, deliveries are posted to without an
    /// [`executor`](Self::executor), or `WORKFLOW_LOCAL_BASE_URL`'s. The
    /// workers of a World with neither an executor nor a base URL don't run.
    pub base_url: Option<String>,
    /// The app's absolute public URL, its origin and any base path, which
    /// webhook URLs are made under. `None` is
    /// [`default_public_url`](crate::worlds::default_public_url)'s.
    pub public_url: Option<String>,
    /// Runs no workers, whatever [`executor`](Self::executor) and
    /// [`base_url`](Self::base_url) say, as `WORKFLOW_POSTGRES_SKIP_WORKERS=1`
    /// also does: the runs this process queues are delivered by the
    /// processes with workers on the same database, job prefix and
    /// deployment. Startup recovery and the retention sweep are skipped.
    pub skip_workers: bool,
    /// The start of the World's Graphile task names (`<jobPrefix>flows`), or
    /// `WORKFLOW_POSTGRES_JOB_PREFIX`'s, or [`DEFAULT_JOB_PREFIX`].
    /// Apps sharing a database keep their jobs apart with distinct
    /// prefixes. Each run is stamped with the prefix of the World that
    /// created it, and startup recovery queues again only the runs stamped
    /// with this World's prefix, and unstamped ones.
    pub job_prefix: Option<String>,
    /// Pins every run to the deployment that started it, as world-postgres's
    /// `deploymentId` does, or `WORKFLOW_POSTGRES_DEPLOYMENT_ID`'s. Set, it
    /// joins the job prefix
    /// (`<jobPrefix><deploymentId>_`), so each deployment's workers take only
    /// the jobs of the runs it started; a message for another deployment's
    /// run goes to that deployment's task, and the World declares deployment
    /// affinity. Letters, digits, `.`, `-`, `_` and `@`, not `postgres`, and
    /// short enough that the effective prefix is at most
    /// [`MAX_JOB_PREFIX_LENGTH`] characters. Unset, every process sharing the
    /// job prefix takes every run, and runs record
    /// [`UNPINNED_DEPLOYMENT_ID`].
    pub deployment_id: Option<String>,
    /// Declares that the World's executor delivers each message to the
    /// deployment it is addressed to, such as a remote executor that posts
    /// to each deployment's flow route. The World then takes the jobs of
    /// every deployment, and [`deployment_id`](Self::deployment_id) only
    /// names its own.
    pub deployment_affinity: bool,
    /// The queue namespace of the runs startup recovery queues again when
    /// they record none, as world-postgres's `namespace`, or
    /// `WORKFLOW_QUEUE_NAMESPACE`'s.
    pub namespace: Option<String>,
    /// The jobs the worker runs at a time, or
    /// `WORKFLOW_POSTGRES_WORKER_CONCURRENCY`'s, or
    /// [`DEFAULT_QUEUE_CONCURRENCY`].
    pub queue_concurrency: Option<usize>,
    /// How often an idle worker looks for jobs, besides being woken by
    /// Graphile Worker's notifications, or
    /// `WORKFLOW_POSTGRES_POLL_INTERVAL_MS`'s, or 500 ms.
    pub poll_interval: Option<Duration>,
    /// How long [`PostgresWorld::close`](super::PostgresWorld::close) waits
    /// for the deliveries running before it aborts them, or
    /// `WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS`'s, or 5 seconds; an aborted
    /// delivery's job is failed for a retry.
    pub shutdown_grace: Option<Duration>,
    /// Seconds a running delivery's job lock may go unrenewed before another
    /// process releases it for redelivery, as world-postgres's
    /// `jobLockStaleSeconds`, or `WORKFLOW_POSTGRES_JOB_LOCK_STALE_SECONDS`'s,
    /// or [`DEFAULT_JOB_LOCK_STALE_SECONDS`]. `Some(0)` neither renews nor
    /// releases locks.
    pub job_lock_stale_seconds: Option<u64>,
    /// How long the data of an ended run is kept, or
    /// `WORKFLOW_POSTGRES_DATA_RETENTION_DAYS`'s, or for good.
    pub data_retention: Option<Duration>,
    /// How long an ended run is kept, or
    /// `WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS`'s, or for good.
    pub metadata_retention: Option<Duration>,
    /// The longest a hook's token is kept past its run, or
    /// `WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS`'s, or
    /// [`DEFAULT_HOOK_RETENTION_LIMIT`].
    pub hook_retention_limit: Option<Duration>,
    /// The most calls that may wait on one lock key; a call that would wait
    /// beyond it fails with `lock_failed` reason `waitlist_full`. `None`
    /// allows the Workflow SDK's 100,000, as world-postgres does.
    pub max_lock_waiters: Option<u64>,
    /// The most concurrency a lock call may ask for; a call asking for more
    /// fails with `lock_failed` reason `concurrency_too_high`. `None` sets
    /// no maximum, as world-postgres does.
    pub max_lock_concurrency: Option<u64>,
    /// The most lock calls closed, lock key states, hooks and tokens one
    /// transaction releases when a run ends; the
    /// World releases the rest in transactions of their own right after.
    /// `None` releases everything in the run's end, as world-postgres does.
    pub max_run_end_records: Option<u32>,
    /// Root keys for the encryption of runs' payloads, each from the time
    /// it applies. `None` falls back to `WORKFLOW_POSTGRES_ENCRYPTION_KEYS`
    /// when the World opens, as world-postgres's `encryptionKeys` does; with
    /// neither, and no
    /// [`get_encryption_key_for_run`](Self::get_encryption_key_for_run),
    /// runs are stored unencrypted. Can't be combined with
    /// `get_encryption_key_for_run`.
    pub encryption_keys: Option<Vec<EncryptionKeyEntry>>,
    /// Resolves each run's key, for key schemes
    /// [`encryption_keys`](Self::encryption_keys) doesn't cover. Can't be
    /// combined with `encryption_keys` or
    /// `WORKFLOW_POSTGRES_ENCRYPTION_KEYS`.
    pub get_encryption_key_for_run: Option<EncryptionKeyFn>,
    /// The time the World decides its calls and retention sweeps by. The database's own times and the
    /// queue's keep to their clocks.
    pub clock: Clock,
}

/// A [`Config`] whose unset fields were read from the environment.
pub(super) struct Settings {
    pub(super) connection_string: String,
    pub(super) pool: Option<PgPool>,
    pub(super) max_pool_size: u32,
    pub(super) schema: String,
    pub(super) graphile_schema: String,
    pub(super) base_url: Option<String>,
    pub(super) public_url: String,
    pub(super) skip_workers: bool,
    /// The scope of rate limit and lock keys, the retention sweep's task and
    /// a run's `app_prefix`.
    pub(super) job_prefix: String,
    pub(super) deployment_id: Option<String>,
    pub(super) deployment_affinity: bool,
    pub(super) namespace: Option<String>,
    pub(super) queue_concurrency: usize,
    pub(super) poll_interval: Duration,
    pub(super) shutdown_grace: Duration,
    pub(super) job_lock_stale_seconds: Option<u64>,
    pub(super) data_retention: Option<Duration>,
    pub(super) metadata_retention: Option<Duration>,
    pub(super) spec_version: u32,
    pub(super) max_events: u32,
    pub(super) hook_retention_limit: Duration,
    pub(super) max_lock_waiters: Option<u64>,
    pub(super) max_lock_concurrency: Option<u64>,
    pub(super) max_run_end_records: Option<u32>,
    pub(super) encryption_keys: Option<Vec<EncryptionKeyEntry>>,
    pub(super) get_encryption_key_for_run: Option<EncryptionKeyFn>,
    pub(super) clock: Clock,
}

/// The retention a variable gives, which must be a positive number of days.
fn retention(name: &str) -> Result<Option<Duration>, Error> {
    let Some(raw) = env::var(name) else {
        return Ok(None);
    };
    match raw.parse::<f64>() {
        Ok(days) if days.is_finite() && days > 0.0 => {
            Ok(Some(Duration::from_secs_f64(days * 86_400.0)))
        }
        _ => Err(Error::new(format!(
            "{name} must be a positive number of days, got {raw:?}"
        ))),
    }
}

impl Settings {
    /// Reads the fields `config` leaves unset from the environment, as
    /// world-postgres does: a retention that is not a positive number of
    /// days is an error, and an invalid stale window is ignored.
    pub(super) fn new(config: Config) -> Result<Self, Error> {
        let data_retention = match config.data_retention {
            None => retention("WORKFLOW_POSTGRES_DATA_RETENTION_DAYS")?,
            set => set,
        };
        let metadata_retention = match config.metadata_retention {
            None => retention("WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS")?,
            set => set,
        };
        Ok(Settings {
            connection_string: config
                .connection_string
                .or_else(|| env::var("WORKFLOW_POSTGRES_URL"))
                .or_else(|| env::var("DATABASE_URL"))
                .unwrap_or_else(|| DEFAULT_CONNECTION_STRING.into()),
            pool: config.pool,
            max_pool_size: config
                .max_pool_size
                .or_else(|| env::positive("WORKFLOW_POSTGRES_MAX_POOL_SIZE"))
                .unwrap_or(10),
            schema: config.schema.unwrap_or_else(|| DEFAULT_SCHEMA.into()),
            graphile_schema: config
                .graphile_schema
                .or_else(|| env::var("GRAPHILE_WORKER_SCHEMA"))
                .unwrap_or_else(|| DEFAULT_GRAPHILE_SCHEMA.into()),
            base_url: config.base_url,
            public_url: public_url(config.public_url.as_deref())?,
            skip_workers: config.skip_workers
                || env::var("WORKFLOW_POSTGRES_SKIP_WORKERS").as_deref() == Some("1"),
            job_prefix: config
                .job_prefix
                .filter(|prefix| !prefix.is_empty())
                .or_else(|| env::var("WORKFLOW_POSTGRES_JOB_PREFIX"))
                .unwrap_or_else(|| DEFAULT_JOB_PREFIX.into()),
            deployment_id: config
                .deployment_id
                .or_else(|| env::var("WORKFLOW_POSTGRES_DEPLOYMENT_ID")),
            deployment_affinity: config.deployment_affinity,
            namespace: config
                .namespace
                .or_else(|| env::var("WORKFLOW_QUEUE_NAMESPACE")),
            queue_concurrency: config
                .queue_concurrency
                .or_else(|| env::positive("WORKFLOW_POSTGRES_WORKER_CONCURRENCY"))
                .unwrap_or(DEFAULT_QUEUE_CONCURRENCY),
            poll_interval: config
                .poll_interval
                .or_else(|| {
                    env::positive("WORKFLOW_POSTGRES_POLL_INTERVAL_MS").map(Duration::from_millis)
                })
                .unwrap_or(Duration::from_millis(500)),
            shutdown_grace: config
                .shutdown_grace
                .or_else(|| {
                    let ms = env::var("WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS")?;
                    ms.parse().ok().map(Duration::from_millis)
                })
                .unwrap_or(Duration::from_secs(5)),
            job_lock_stale_seconds: config.job_lock_stale_seconds.or_else(|| {
                let seconds: f64 = env::var("WORKFLOW_POSTGRES_JOB_LOCK_STALE_SECONDS")?
                    .parse()
                    .ok()?;
                (seconds.is_finite() && (seconds == 0.0 || seconds >= 1.0))
                    .then_some(seconds as u64)
            }),
            data_retention,
            metadata_retention,
            spec_version: env::spec_version(SPEC_VERSION_LOCKS)?,
            max_events: env::positive("WORKFLOW_MAX_EVENTS").unwrap_or(DEFAULT_MAX_EVENTS),
            hook_retention_limit: config
                .hook_retention_limit
                .or_else(|| env::days("WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS"))
                .unwrap_or(DEFAULT_HOOK_RETENTION_LIMIT),
            max_lock_waiters: config.max_lock_waiters,
            max_lock_concurrency: config.max_lock_concurrency,
            max_run_end_records: config.max_run_end_records,
            encryption_keys: config.encryption_keys,
            get_encryption_key_for_run: config.get_encryption_key_for_run,
            clock: config.clock,
        })
    }

    /// The effective job prefix, as world-postgres's `resolveJobPrefix`
    /// makes it: the base prefix, and the deployment ID and `_` when one is
    /// set and the World takes only its jobs. The prefix of the World's own tasks, and the one stamped on the
    /// runs it creates. Fails for an unusable deployment ID.
    pub(super) fn effective_job_prefix(&self) -> Result<String, Error> {
        let own = self.deployment_id.as_deref();
        job_prefix_of(&self.job_prefix, own.filter(|_| !self.deployment_affinity))
    }

    /// The Graphile task the World's workers take its jobs from:
    /// `<effective job prefix>flows`.
    pub(super) fn flows_task(&self) -> Result<String, Error> {
        Ok(format!("{}flows", self.effective_job_prefix()?))
    }

    /// The Graphile task of the retention sweep, shared by every deployment
    /// of the app: `<base job prefix>retention_sweep`.
    pub(super) fn retention_sweep_task(&self) -> String {
        format!("{}retention_sweep", self.job_prefix)
    }

    /// The deployment ID the World reports and its runs record: the
    /// configured one, or [`UNPINNED_DEPLOYMENT_ID`].
    pub(super) fn reported_deployment_id(&self) -> &str {
        self.deployment_id
            .as_deref()
            .unwrap_or(UNPINNED_DEPLOYMENT_ID)
    }

    /// The task of another deployment's runs, as world-postgres's
    /// `deploymentTask`: a pinned run's messages go to the workers of the
    /// deployment that started it, and an unpinned run's (one recorded with
    /// [`UNPINNED_DEPLOYMENT_ID`]) to the unpinned task. `None` means the
    /// World's own task, as for an ID that names no deployment's task.
    pub(super) fn deployment_task(&self, deployment_id: &str) -> Option<String> {
        if deployment_id.is_empty()
            || deployment_id == self.reported_deployment_id()
            || self.deployment_affinity
        {
            return None;
        }
        if deployment_id == UNPINNED_DEPLOYMENT_ID {
            return Some(format!("{}flows", self.job_prefix));
        }
        job_prefix_of(&self.job_prefix, Some(deployment_id))
            .ok()
            .map(|prefix| format!("{prefix}flows"))
    }
}

/// The effective job prefix of `deployment_id` under the base prefix
/// `base`: `base` without a deployment, `<base><deploymentId>_` with one.
/// Fails unless the deployment ID is letters, digits, `.`, `-`, `_` and
/// `@`, not [`UNPINNED_DEPLOYMENT_ID`], and short enough that the prefix is
/// at most [`MAX_JOB_PREFIX_LENGTH`] characters.
pub fn job_prefix_of(base: &str, deployment_id: Option<&str>) -> Result<String, Error> {
    let Some(deployment_id) = deployment_id else {
        return Ok(base.to_owned());
    };
    let max = MAX_JOB_PREFIX_LENGTH.saturating_sub(base.len() + 1);
    let valid = !deployment_id.is_empty()
        && deployment_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '@' | '-'))
        && deployment_id.len() <= max
        && deployment_id != UNPINNED_DEPLOYMENT_ID;
    if !valid {
        return Err(Error::new(format!(
            "invalid Postgres World deployment_id {deployment_id:?}"
        )));
    }
    Ok(format!("{base}{deployment_id}_"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(config: Config) -> Settings {
        Settings::new(config).unwrap()
    }

    #[test]
    fn prefixes_and_tasks_follow_the_deployment() {
        let config = settings(Config::default());
        assert_eq!(config.effective_job_prefix().unwrap(), "workflow_");
        assert_eq!(config.flows_task().unwrap(), "workflow_flows");
        assert_eq!(config.reported_deployment_id(), "postgres");
        assert_eq!(config.deployment_task("postgres"), None);
        assert_eq!(
            config.deployment_task("v2").as_deref(),
            Some("workflow_v2_flows")
        );

        let pinned = settings(Config {
            job_prefix: Some("app_".into()),
            deployment_id: Some("v1.2@x".into()),
            ..Config::default()
        });
        assert_eq!(pinned.effective_job_prefix().unwrap(), "app_v1.2@x_");
        assert_eq!(pinned.flows_task().unwrap(), "app_v1.2@x_flows");
        assert_eq!(pinned.retention_sweep_task(), "app_retention_sweep");
        assert_eq!(pinned.deployment_task("v1.2@x"), None);
        assert_eq!(pinned.deployment_task(""), None);
        assert_eq!(
            pinned.deployment_task("postgres").as_deref(),
            Some("app_flows")
        );
        assert_eq!(pinned.deployment_task("bad id"), None);

        let shared = settings(Config {
            job_prefix: Some("app_".into()),
            deployment_id: Some("v2".into()),
            deployment_affinity: true,
            ..Config::default()
        });
        assert_eq!(shared.flows_task().unwrap(), "app_flows");
        assert_eq!(shared.reported_deployment_id(), "v2");
        assert_eq!(shared.deployment_task("v1"), None);

        let long = "x".repeat(73);
        for bad in ["postgres", "a b", "", long.as_str()] {
            assert!(job_prefix_of("workflow_", Some(bad)).is_err(), "{bad}");
        }
        assert!(job_prefix_of("workflow_", Some(&"x".repeat(72))).is_ok());
    }
}
