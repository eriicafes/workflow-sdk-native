//! The time the SDK and its Worlds read.
//!
//! Every time the host reads outside workflow code (the time a delivery
//! starts at, the time [`now`](crate::now) returns in steps, the Local
//! queue's due times) is [`system_now`]. A World decides its calls, such as
//! the time it records an event at or when a lock's lease runs out, by the
//! [`Clock`] its configuration names, which is the same time unless a test
//! sets another.
//!
//! With the `testing` feature, the system time follows Tokio's clock: on a
//! runtime whose time is paused (`#[tokio::test(start_paused = true)]` or
//! [`tokio::time::pause`]), it is the time the clock was paused at plus how
//! far Tokio's clock has advanced since. The Local queue's timers are Tokio
//! timers, so a paused runtime that has nothing else to do advances its
//! clock to the next one at once, and a workflow's sleep of any length ends
//! as soon as everything else waits, as go-workflow's tests run under
//! `testing/synctest`.

use std::fmt;
use std::sync::Arc;
use std::time::SystemTime;

use workflow_sdk_rs_core::protocol::time::Timestamp;

/// The time a World decides its calls by: the system time unless a test
/// sets another, as go-workflow's World configurations take a `Now`
/// function. Clones share it.
///
/// ```
/// use std::sync::Arc;
/// use std::sync::atomic::{AtomicU64, Ordering};
/// use std::time::{Duration, SystemTime};
/// use workflow::worlds::Clock;
///
/// let millis = Arc::new(AtomicU64::new(1_000));
/// let clock = Clock::from_fn({
///     let millis = millis.clone();
///     move || SystemTime::UNIX_EPOCH + Duration::from_millis(millis.load(Ordering::SeqCst))
/// });
/// millis.store(2_000, Ordering::SeqCst);
/// assert_eq!(clock.now(), SystemTime::UNIX_EPOCH + Duration::from_secs(2));
/// ```
#[derive(Clone, Default)]
pub struct Clock {
    now: Option<Arc<dyn Fn() -> SystemTime + Send + Sync>>,
}

impl Clock {
    /// The system time, which follows a paused Tokio clock with the
    /// `testing` feature.
    pub fn system() -> Self {
        Clock::default()
    }

    /// A clock that reads `now`.
    pub fn from_fn(now: impl Fn() -> SystemTime + Send + Sync + 'static) -> Self {
        Clock {
            now: Some(Arc::new(now)),
        }
    }

    /// Reports whether the clock is the system time.
    pub fn is_system(&self) -> bool {
        self.now.is_none()
    }

    /// The clock's current time.
    pub fn now(&self) -> SystemTime {
        match &self.now {
            Some(now) => now(),
            None => system_now(),
        }
    }

    /// The clock's current time, in protocol milliseconds.
    #[cfg_attr(not(any(feature = "local", feature = "postgres")), allow(dead_code))]
    pub(crate) fn timestamp(&self) -> Timestamp {
        crate::error::timestamp(self.now())
    }
}

impl fmt::Debug for Clock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.is_system() {
            "Clock::system()"
        } else {
            "Clock::from_fn(..)"
        })
    }
}

/// The system time. With the `testing` feature it follows Tokio's clock,
/// which a paused runtime advances virtually.
pub(crate) fn system_now() -> SystemTime {
    #[cfg(feature = "testing")]
    {
        // Tokio's clock and the monotonic clock read alike unless Tokio's
        // is paused; the difference is how far the paused clock is ahead
        // of the real time, or behind it.
        let virtual_now = tokio::time::Instant::now().into_std();
        let real_now = std::time::Instant::now();
        let wall = SystemTime::now();
        match virtual_now.checked_duration_since(real_now) {
            Some(ahead) => wall + ahead,
            None => wall - real_now.duration_since(virtual_now),
        }
    }
    #[cfg(not(feature = "testing"))]
    {
        SystemTime::now()
    }
}

#[cfg(all(test, feature = "testing"))]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_system_time_follows_a_paused_tokio_clock() {
        let before = system_now();
        tokio::time::sleep(Duration::from_secs(30 * 86_400)).await;
        let after = system_now();
        let elapsed = after.duration_since(before).unwrap();
        // The clocks are read a moment apart, which may show as a
        // fraction of a millisecond either way.
        assert!(
            elapsed > Duration::from_secs(30 * 86_400) - Duration::from_millis(1),
            "{elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(30 * 86_400 + 5),
            "{elapsed:?}"
        );
    }

    #[tokio::test]
    async fn the_system_time_is_the_wall_time_when_tokio_runs_in_real_time() {
        let wall = SystemTime::now();
        let now = system_now();
        let skew = now
            .duration_since(wall)
            .unwrap_or_else(|error| error.duration());
        assert!(skew < Duration::from_millis(50), "{skew:?}");
    }

    #[test]
    fn a_clock_from_a_function_reads_it() {
        let clock = Clock::from_fn(|| SystemTime::UNIX_EPOCH + Duration::from_millis(1_234));
        assert!(!clock.is_system());
        assert_eq!(clock.timestamp(), Timestamp(1_234));
        assert!(Clock::system().is_system());
    }
}
