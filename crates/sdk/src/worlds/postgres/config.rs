//! The World's configuration, as world-postgres's `config.ts` resolves it,
//! and the Graphile task names its job prefix and deployment make.

use std::collections::BTreeMap;
use std::time::Duration;

use sqlx::PgPool;
use workflow_sdk_rs_core::protocol::SPEC_VERSION_LOCKS;

use super::keys::{EncryptionKeyEntry, EncryptionKeyFn};
use crate::Error;

/// The connection string used when the environment names none.
pub const DEFAULT_CONNECTION_STRING: &str = "postgres://world:world@localhost:5432/world";

/// The schema the World's tables are in.
pub const DEFAULT_SCHEMA: &str = "workflow";

/// The schema Graphile Worker's tables are in.
pub const DEFAULT_GRAPHILE_SCHEMA: &str = "graphile_worker";

/// The most events a run records, unless configured otherwise.
pub const DEFAULT_MAX_EVENTS: u32 = 25_000;

/// The longest a hook's token is kept past its run, in days, unless
/// configured otherwise.
pub const DEFAULT_HOOK_RETENTION_LIMIT_DAYS: f64 = 30.0;

/// The jobs the worker runs at a time, unless configured otherwise.
pub const DEFAULT_WORKER_CONCURRENCY: usize = 50;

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

/// The stale window of a delivery's job lock when none is configured: jobs
/// that own a run's delivery lease, of workers registered as renewing, are
/// released for redelivery once their lock goes unrenewed this long.
pub const DEFAULT_RUN_LEASE_LOCK_STALE_SECONDS: u64 = 300;

/// The lowest spec version `WORKFLOW_SPEC_VERSION` may set.
const SPEC_VERSION_SUPPORTS_SLOT_IDENTITY: u32 = 6;

/// The spec version an out-of-range `WORKFLOW_SPEC_VERSION` falls back to.
const SPEC_VERSION_DEFAULT_MINTED: u32 = 8;

/// How the World connects and runs.
#[derive(Clone, Debug)]
pub struct Config {
    /// The database's connection string.
    pub connection_string: String,
    /// A pool to use instead of connecting with
    /// [`connection_string`](Self::connection_string). The World leaves it
    /// open when it closes.
    pub pool: Option<PgPool>,
    /// The most connections the World's own pool opens.
    pub max_pool_size: u32,
    /// The schema of the World's tables.
    pub schema: String,
    /// The schema of Graphile Worker's tables.
    pub graphile_schema: String,
    /// The start of the World's Graphile task names (`<jobPrefix>flows`).
    /// Apps sharing a database keep their jobs apart with distinct
    /// prefixes. Each run is stamped with the prefix of the World that
    /// created it, and startup recovery queues again only the runs stamped
    /// with this World's prefix, and unstamped ones.
    pub job_prefix: String,
    /// Pins every run to the deployment that started it, as world-postgres's
    /// `deploymentId` does. Set, it joins the job prefix
    /// (`<jobPrefix><deploymentId>_`), so each deployment's workers take only
    /// the jobs of the runs it started; a message for another deployment's
    /// run goes to that deployment's task, and the World declares deployment
    /// affinity. Letters, digits, `.`, `-`, `_` and `@`, not `postgres`, and
    /// short enough that the effective prefix is at most
    /// [`MAX_JOB_PREFIX_LENGTH`] characters. Unset, every process sharing the
    /// job prefix takes every run, and runs record
    /// [`UNPINNED_DEPLOYMENT_ID`].
    pub deployment_id: Option<String>,
    /// The queue namespace of the runs startup recovery queues again when
    /// they record none, as world-postgres's `namespace`. `None` reads
    /// `WORKFLOW_QUEUE_NAMESPACE`.
    pub namespace: Option<String>,
    /// The app's base URL, which webhook URLs and a run's metadata are made
    /// under, and the flow route is posted to with
    /// [`deliver_over_http`](Self::deliver_over_http). `None` resolves it as
    /// world-postgres does: `WORKFLOW_LOCAL_BASE_URL`, then
    /// `http://localhost:` and `PORT`, then
    /// [`default_base_url`](crate::worlds::default_base_url).
    pub base_url: Option<String>,
    /// Delivers each job by posting it to the app's flow route under the
    /// base URL (`/.well-known/workflow/v1/flow`), or to the route
    /// registered for its queue prefix, as world-postgres does when no
    /// handler is registered in process, instead of executing it with the
    /// World's executor.
    pub deliver_over_http: bool,
    /// The app route each queue prefix's messages are posted to in place of
    /// the flow route, as world-postgres's `registerRoute`. The route is
    /// recorded on the prefix's jobs, so a worker of another process that
    /// takes one posts it there too.
    pub routes: BTreeMap<String, String>,
    /// The jobs the worker runs at a time.
    pub worker_concurrency: usize,
    /// How often an idle worker looks for jobs, besides being woken by
    /// Graphile Worker's notifications.
    pub poll_interval: Duration,
    /// Runs no worker: the runs this process queues are delivered by the
    /// processes with workers on the same database, job prefix and
    /// deployment. Startup recovery is skipped.
    pub skip_workers: bool,
    /// How long [`PostgresWorld::close`](super::PostgresWorld::close) waits
    /// for the deliveries running before it aborts them; an aborted
    /// delivery's job is failed for a retry.
    pub shutdown_grace: Duration,
    /// Seconds a running delivery's job lock may go unrenewed before another
    /// process releases it for redelivery, as world-postgres's
    /// `jobLockStaleSeconds`. `None` renews every delivery's lock and
    /// releases only the jobs that own a run's delivery lease, of workers
    /// registered as renewing, after
    /// [`DEFAULT_RUN_LEASE_LOCK_STALE_SECONDS`]; `Some(0)` neither renews nor
    /// releases; any other value releases every job of the World's tasks
    /// after that long.
    pub job_lock_stale_seconds: Option<u64>,
    /// How long the data of an ended run is kept, if not for good.
    pub data_retention: Option<Duration>,
    /// How long an ended run is kept, if not for good.
    pub metadata_retention: Option<Duration>,
    /// The spec version new runs get.
    pub spec_version: u32,
    /// The most events a run records.
    pub max_events: u32,
    /// The longest a hook's token is kept past its run, in days.
    pub hook_retention_limit_days: f64,
    /// The most calls that may wait on one lock key; a call that would wait
    /// beyond it fails with `lock_failed` reason `waitlist_full`. `None`
    /// allows the Workflow SDK's 100,000, as world-postgres does.
    pub max_lock_waiters: Option<u64>,
    /// The most concurrency a lock call may ask for; a call asking for more
    /// fails with `lock_failed` reason `concurrency_too_high`. `None` sets
    /// no maximum, as world-postgres does.
    pub max_lock_concurrency: Option<u64>,
    /// The most lock calls closed, lock key states, hooks and tokens one
    /// transaction releases when a run ends, or a lock tick closes; the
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
    /// The time the World decides its calls and retention sweeps by, as
    /// go-workflow's `Config.Now`. The database's own times and the
    /// queue's keep to their clocks.
    pub clock: crate::worlds::Clock,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            connection_string: DEFAULT_CONNECTION_STRING.into(),
            pool: None,
            max_pool_size: 20,
            schema: DEFAULT_SCHEMA.into(),
            graphile_schema: DEFAULT_GRAPHILE_SCHEMA.into(),
            job_prefix: DEFAULT_JOB_PREFIX.into(),
            deployment_id: None,
            namespace: None,
            base_url: None,
            deliver_over_http: false,
            routes: BTreeMap::new(),
            worker_concurrency: DEFAULT_WORKER_CONCURRENCY,
            poll_interval: Duration::from_millis(500),
            skip_workers: false,
            shutdown_grace: Duration::from_millis(5000),
            job_lock_stale_seconds: None,
            data_retention: None,
            metadata_retention: None,
            spec_version: SPEC_VERSION_LOCKS,
            max_events: DEFAULT_MAX_EVENTS,
            hook_retention_limit_days: DEFAULT_HOOK_RETENTION_LIMIT_DAYS,
            max_lock_waiters: None,
            max_lock_concurrency: None,
            max_run_end_records: None,
            encryption_keys: None,
            get_encryption_key_for_run: None,
            clock: crate::worlds::Clock::system(),
        }
    }
}

impl Config {
    /// The configuration world-postgres reads from the environment:
    /// `WORKFLOW_POSTGRES_URL` (or `DATABASE_URL`),
    /// `WORKFLOW_POSTGRES_MAX_POOL_SIZE`, `WORKFLOW_POSTGRES_JOB_PREFIX`,
    /// `WORKFLOW_POSTGRES_DEPLOYMENT_ID`, `WORKFLOW_QUEUE_NAMESPACE`,
    /// `WORKFLOW_POSTGRES_WORKER_CONCURRENCY`,
    /// `WORKFLOW_POSTGRES_POLL_INTERVAL_MS`, `WORKFLOW_POSTGRES_SKIP_WORKERS`
    /// (`1`), `WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS`,
    /// `WORKFLOW_POSTGRES_JOB_LOCK_STALE_SECONDS`,
    /// `WORKFLOW_POSTGRES_DATA_RETENTION_DAYS`,
    /// `WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS`,
    /// `WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS`, `WORKFLOW_SPEC_VERSION`
    /// and `WORKFLOW_MAX_EVENTS`. A retention that is not a positive number
    /// of days, and an unusable deployment ID, are errors, as in
    /// world-postgres; an invalid stale window is ignored.
    /// `WORKFLOW_POSTGRES_ENCRYPTION_KEYS` is read when the World opens,
    /// unless [`Config::encryption_keys`] is set.
    pub fn from_env() -> Result<Self, Error> {
        let var = |name: &str| {
            std::env::var(name)
                .ok()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        let number = |name: &str| var(name).and_then(|value| value.parse::<u64>().ok());
        let retention = |name: &str| -> Result<Option<Duration>, Error> {
            let Some(raw) = var(name) else {
                return Ok(None);
            };
            match raw.parse::<f64>() {
                Ok(days) if days.is_finite() && days > 0.0 => {
                    Ok(Some(Duration::from_secs_f64(days * 86_400.0)))
                }
                _ => Err(Error::new(format!(
                    "{name} must be a positive number of days, got {raw:?}. Leave it unset to keep finished runs."
                ))),
            }
        };
        let defaults = Config::default();
        let config = Config {
            connection_string: var("WORKFLOW_POSTGRES_URL")
                .or_else(|| var("DATABASE_URL"))
                .unwrap_or(defaults.connection_string),
            max_pool_size: number("WORKFLOW_POSTGRES_MAX_POOL_SIZE")
                .filter(|size| *size > 0)
                .map_or(defaults.max_pool_size, |size| size as u32),
            job_prefix: var("WORKFLOW_POSTGRES_JOB_PREFIX").unwrap_or(defaults.job_prefix),
            deployment_id: var("WORKFLOW_POSTGRES_DEPLOYMENT_ID"),
            namespace: var("WORKFLOW_QUEUE_NAMESPACE"),
            worker_concurrency: number("WORKFLOW_POSTGRES_WORKER_CONCURRENCY")
                .filter(|size| *size > 0)
                .map_or(defaults.worker_concurrency, |size| size as usize),
            poll_interval: number("WORKFLOW_POSTGRES_POLL_INTERVAL_MS")
                .filter(|ms| *ms > 0)
                .map_or(defaults.poll_interval, Duration::from_millis),
            skip_workers: var("WORKFLOW_POSTGRES_SKIP_WORKERS").as_deref() == Some("1"),
            shutdown_grace: number("WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS")
                .map_or(defaults.shutdown_grace, Duration::from_millis),
            job_lock_stale_seconds: var("WORKFLOW_POSTGRES_JOB_LOCK_STALE_SECONDS")
                .and_then(|raw| raw.parse::<f64>().ok())
                .filter(|seconds| seconds.is_finite() && (*seconds == 0.0 || *seconds >= 1.0))
                .map(|seconds| seconds as u64),
            data_retention: retention("WORKFLOW_POSTGRES_DATA_RETENTION_DAYS")?,
            metadata_retention: retention("WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS")?,
            spec_version: var("WORKFLOW_SPEC_VERSION").map_or(defaults.spec_version, |value| {
                value
                    .parse()
                    .ok()
                    .filter(|version| {
                        (SPEC_VERSION_SUPPORTS_SLOT_IDENTITY..=SPEC_VERSION_LOCKS).contains(version)
                    })
                    .unwrap_or(SPEC_VERSION_DEFAULT_MINTED)
            }),
            max_events: number("WORKFLOW_MAX_EVENTS")
                .filter(|max| *max > 0 && *max <= u64::from(u32::MAX))
                .map_or(defaults.max_events, |max| max as u32),
            hook_retention_limit_days: var("WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS")
                .and_then(|value| value.parse().ok())
                .filter(|days: &f64| days.is_finite() && *days >= 0.0)
                .unwrap_or(defaults.hook_retention_limit_days),
            ..defaults
        };
        config.effective_job_prefix()?;
        Ok(config)
    }

    /// The base job prefix: [`job_prefix`](Self::job_prefix), or
    /// [`DEFAULT_JOB_PREFIX`] when empty. The scope of rate limit and lock
    /// keys, the retention sweep's task and a run's `app_prefix`.
    pub fn base_job_prefix(&self) -> &str {
        if self.job_prefix.is_empty() {
            DEFAULT_JOB_PREFIX
        } else {
            &self.job_prefix
        }
    }

    /// The effective job prefix, as world-postgres's `resolveJobPrefix`
    /// makes it: the base prefix, and the deployment ID and `_` when one is
    /// set. The prefix of the World's own tasks, and the one stamped on the
    /// runs it creates. Fails for an unusable deployment ID.
    pub fn effective_job_prefix(&self) -> Result<String, Error> {
        job_prefix_of(self.base_job_prefix(), self.deployment_id.as_deref())
    }

    /// The Graphile task the World's workers take its jobs from:
    /// `<effective job prefix>flows`.
    pub fn flows_task(&self) -> Result<String, Error> {
        Ok(format!("{}flows", self.effective_job_prefix()?))
    }

    /// The Graphile task of the retention sweep, shared by every deployment
    /// of the app: `<base job prefix>retention_sweep`.
    pub fn retention_sweep_task(&self) -> String {
        format!("{}retention_sweep", self.base_job_prefix())
    }

    /// The deployment ID the World reports and its runs record: the
    /// configured one, or [`UNPINNED_DEPLOYMENT_ID`].
    pub fn reported_deployment_id(&self) -> &str {
        self.deployment_id
            .as_deref()
            .unwrap_or(UNPINNED_DEPLOYMENT_ID)
    }

    /// The task of another deployment's runs, as world-postgres's
    /// `deploymentTask`: a pinned run's messages go to the workers of the
    /// deployment that started it, and an unpinned run's (one recorded with
    /// [`UNPINNED_DEPLOYMENT_ID`]) to the unpinned task. `None` means the
    /// World's own task, as for an ID that names no deployment's task.
    pub fn deployment_task(&self, deployment_id: &str) -> Option<String> {
        if deployment_id.is_empty() || deployment_id == self.reported_deployment_id() {
            return None;
        }
        if deployment_id == UNPINNED_DEPLOYMENT_ID {
            return Some(format!("{}flows", self.base_job_prefix()));
        }
        job_prefix_of(self.base_job_prefix(), Some(deployment_id))
            .ok()
            .map(|prefix| format!("{prefix}flows"))
    }

    /// The app's base URL: [`base_url`](Self::base_url), or as
    /// world-postgres resolves the URL it posts deliveries to.
    pub fn resolved_base_url(&self) -> String {
        if let Some(url) = &self.base_url {
            return url.trim_end_matches('/').to_owned();
        }
        let var = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
        if let Some(url) = var("WORKFLOW_LOCAL_BASE_URL") {
            return url.trim_end_matches('/').to_owned();
        }
        if let Some(port) = var("PORT") {
            return format!("http://localhost:{port}");
        }
        crate::worlds::default_base_url()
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
            "Invalid Postgres World deploymentId {deployment_id:?}: use letters, digits, \".\", \"-\", \"_\" or \"@\", at most {max} characters with jobPrefix {base:?}, and not {UNPINNED_DEPLOYMENT_ID:?}"
        )));
    }
    Ok(format!("{base}{deployment_id}_"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_and_tasks_follow_the_deployment() {
        let config = Config::default();
        assert_eq!(config.effective_job_prefix().unwrap(), "workflow_");
        assert_eq!(config.flows_task().unwrap(), "workflow_flows");
        assert_eq!(config.reported_deployment_id(), "postgres");
        assert_eq!(config.deployment_task("postgres"), None);
        assert_eq!(
            config.deployment_task("v2").as_deref(),
            Some("workflow_v2_flows")
        );

        let pinned = Config {
            job_prefix: "app_".into(),
            deployment_id: Some("v1.2@x".into()),
            ..Config::default()
        };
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

        let long = "x".repeat(73);
        for bad in ["postgres", "a b", "", long.as_str()] {
            assert!(job_prefix_of("workflow_", Some(bad)).is_err(), "{bad}");
        }
        assert!(job_prefix_of("workflow_", Some(&"x".repeat(72))).is_ok());
    }
}
