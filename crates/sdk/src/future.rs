//! Deterministic combinators for workflow code.
//!
//! A replay must reach the same commands in the same order every time, so
//! these poll their futures in argument order, and those that pick one
//! favor the first ready future. `futures::select!` and `tokio::select!`
//! pick at random, and `tokio::spawn` runs code outside the replay:
//! workflow code uses these instead, and [`join!`](crate::join),
//! [`try_join!`](crate::try_join) and [`select!`](crate::select) for
//! futures of different types. They are ordinary futures, so they work
//! outside workflow code too.
//!
//! The combinators over a list give each future its own waker, so a wake
//! polls only the futures it woke, in argument order: a fan-out of `N`
//! steps costs `N` polls in all, not `N` per step that finishes.
//!
//! # Losers
//!
//! [`select_all`], [`race`], [`any`], [`timeout`] and
//! [`select!`](crate::select) drop the futures that lose, as `try_join_all`
//! drops those still pending when one fails, and [`select`] returns its
//! loser for the caller to await or drop. Dropping a future in workflow
//! code does not undo what it started:
//!
//! - a step it awaits keeps running, and its result is recorded;
//! - a [`sleep`](crate::sleep) stays a recorded wait, which wakes the run
//!   once when it fires;
//! - to stop a losing step, hand it an [`AbortSignal`](crate::AbortSignal)
//!   that the step follows, such as with
//!   [`AbortSignal::run`](crate::AbortSignal::run), and abort its
//!   controller once the race settles, as
//!   [`AbortController::abort_on_drop`](crate::AbortController::abort_on_drop)
//!   does when its guard is dropped.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

/// One of two values, as [`select`] returns it: futures' own `Either`.
pub use futures_util::future::Either;

/// Waits for both futures and returns their outputs.
pub async fn join<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let mut a = Slot::new(a);
    let mut b = Slot::new(b);
    std::future::poll_fn(|cx| {
        let a_ready = a.poll(cx);
        let b_ready = b.poll(cx);
        if a_ready && b_ready {
            Poll::Ready((a.take(), b.take()))
        } else {
            Poll::Pending
        }
    })
    .await
}

/// Waits for every future and returns their outputs in order.
pub async fn join_all<F: Future>(futures: impl IntoIterator<Item = F>) -> Vec<F::Output> {
    let mut slots = Slots::new(futures);
    std::future::poll_fn(|cx| {
        slots.poll_woken(cx, |_| false);
        if slots.all_ready() {
            Poll::Ready(slots.take_all())
        } else {
            Poll::Pending
        }
    })
    .await
}

/// Waits for every future and returns their values in order, or the first
/// error to arrive. Futures that are still pending when one fails are
/// dropped.
///
/// The error is the first to arrive, not the first in argument order: a
/// later future that fails before an earlier one does decides it. Among
/// futures that finish at the same poll, the first in argument order wins.
pub async fn try_join_all<T, E, F: Future<Output = Result<T, E>>>(
    futures: impl IntoIterator<Item = F>,
) -> Result<Vec<T>, E> {
    let mut slots = Slots::new(futures);
    std::future::poll_fn(|cx| {
        if let Some(index) = slots.poll_woken(cx, |output| output.is_err()) {
            let Err(error) = slots.take(index) else {
                unreachable!("the output is an error")
            };
            return Poll::Ready(Err(error));
        }
        if !slots.all_ready() {
            return Poll::Pending;
        }
        Poll::Ready(Ok(slots
            .take_all()
            .into_iter()
            .map(|output| match output {
                Ok(value) => value,
                Err(_) => unreachable!("errors returned already"),
            })
            .collect()))
    })
    .await
}

/// Waits for the first of two futures, favoring the first when both are
/// ready, and returns its output with the other future, as
/// `futures::future::select` does: await the loser to wait for it too, or
/// drop it (see [Losers](self#losers)). Both futures must be `Unpin`: pin
/// one that isn't with [`std::pin::pin!`] or [`Box::pin`].
///
/// ```ignore
/// let step = std::pin::pin!(charge_card(order));
/// match workflow::future::select(step, workflow::sleep(Duration::from_secs(60))).await {
///     Either::Left((receipt, _timer)) => receipt,
///     // The step still runs: awaiting it takes its result.
///     Either::Right(((), step)) => step.await,
/// }
/// ```
pub async fn select<A, B>(a: A, b: B) -> Either<(A::Output, B), (B::Output, A)>
where
    A: Future + Unpin,
    B: Future + Unpin,
{
    let mut futures = Some((a, b));
    std::future::poll_fn(move |cx| {
        let (a, b) = futures
            .as_mut()
            .expect("select is not polled once it is ready");
        if let Poll::Ready(output) = Pin::new(a).poll(cx) {
            let (_, b) = futures.take().expect("the futures are held");
            return Poll::Ready(Either::Left((output, b)));
        }
        if let Poll::Ready(output) = Pin::new(b).poll(cx) {
            let (a, _) = futures.take().expect("the futures are held");
            return Poll::Ready(Either::Right((output, a)));
        }
        Poll::Pending
    })
    .await
}

/// Waits for the first ready future, in argument order, and returns its
/// output and index. The others are dropped: see [Losers](self#losers).
///
/// # Panics
///
/// When `futures` is empty.
pub async fn select_all<F: Future>(futures: impl IntoIterator<Item = F>) -> (F::Output, usize) {
    let mut slots = Slots::new(futures);
    assert!(!slots.is_empty(), "select_all of no futures");
    std::future::poll_fn(|cx| match slots.poll_woken(cx, |_| true) {
        Some(index) => Poll::Ready((slots.take(index), index)),
        None => Poll::Pending,
    })
    .await
}

/// Waits for the first ready future, in argument order, and returns its
/// output, as JavaScript's `Promise.race` does. The others are dropped: see
/// [Losers](self#losers). For futures of different types, use
/// [`select!`](crate::select).
///
/// # Panics
///
/// When `futures` is empty.
pub async fn race<F: Future>(futures: impl IntoIterator<Item = F>) -> F::Output {
    select_all(futures).await.0
}

/// Waits for the first future that succeeds and returns its value, as
/// JavaScript's `Promise.any` does; the others are dropped: see
/// [Losers](self#losers). Among futures that succeed at the same poll, the
/// first in argument order wins. When every future fails, returns an
/// [`AggregateError`] of their errors in argument order.
pub async fn any<T, E, F: Future<Output = Result<T, E>>>(
    futures: impl IntoIterator<Item = F>,
) -> Result<T, AggregateError<E>> {
    let mut slots = Slots::new(futures);
    std::future::poll_fn(|cx| {
        if let Some(index) = slots.poll_woken(cx, |output| output.is_ok()) {
            let Ok(value) = slots.take(index) else {
                unreachable!("the output is a value")
            };
            return Poll::Ready(Ok(value));
        }
        if !slots.all_ready() {
            return Poll::Pending;
        }
        Poll::Ready(Err(AggregateError {
            errors: slots
                .take_all()
                .into_iter()
                .map(|output| match output {
                    Err(error) => error,
                    Ok(_) => unreachable!("values returned already"),
                })
                .collect(),
        }))
    })
    .await
}

/// Waits for `future` at most `duration`: its output, or a `TimeoutError`
/// once `duration` passed first. In workflow code the wait is a durable
/// timer, so every replay times out at the same point. The future is
/// dropped when it times out; to stop a step it awaits, hand the step an
/// [`AbortSignal::timeout`](crate::AbortSignal::timeout) instead.
///
/// In workflow code each call records a wait, which stays recorded when
/// the future wins and wakes the run once when it fires: a `timeout` in a
/// loop leaves one wait, and one wake-up, per iteration. Time a whole loop
/// with one `timeout` around it, or race each iteration against a deadline
/// with [`sleep_until`](crate::sleep_until) of one fixed time.
pub async fn timeout<F: std::future::IntoFuture>(
    duration: std::time::Duration,
    future: F,
) -> Result<F::Output, crate::Error> {
    let future = std::pin::pin!(future.into_future());
    match select(future, crate::sleep(duration)).await {
        Either::Left((output, _)) => Ok(output),
        Either::Right(((), _)) => Err(crate::Error::named(
            "TimeoutError",
            format!("The operation timed out after {}ms", duration.as_millis()),
        )),
    }
}

/// Every error of an [`any`] whose futures all failed, in argument order,
/// as JavaScript's `AggregateError` holds them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregateError<E> {
    errors: Vec<E>,
}

impl<E> AggregateError<E> {
    /// The errors, in argument order.
    pub fn errors(&self) -> &[E] {
        &self.errors
    }

    /// Returns the errors, in argument order.
    pub fn into_errors(self) -> Vec<E> {
        self.errors
    }
}

impl<E> std::fmt::Display for AggregateError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("All promises were rejected")
    }
}

impl<E: std::fmt::Debug> std::error::Error for AggregateError<E> {}

impl<E: Into<crate::Error>> From<AggregateError<E>> for crate::Error {
    /// The SDK's `AggregateError`, caused by the first error.
    fn from(aggregate: AggregateError<E>) -> Self {
        let error = crate::Error::named("AggregateError", "All promises were rejected");
        match aggregate.errors.into_iter().next() {
            Some(first) => error.with_cause(first.into()),
            None => error,
        }
    }
}

/// A future and, once it is ready, its output.
enum Slot<F: Future> {
    Pending(Pin<Box<F>>),
    Ready(F::Output),
    Taken,
}

impl<F: Future> Slot<F> {
    fn new(future: F) -> Self {
        Slot::Pending(Box::pin(future))
    }

    /// Polls a pending future and reports whether the slot is ready.
    fn poll(&mut self, cx: &mut Context<'_>) -> bool {
        if let Slot::Pending(future) = self {
            match future.as_mut().poll(cx) {
                Poll::Ready(output) => *self = Slot::Ready(output),
                Poll::Pending => return false,
            }
        }
        true
    }

    fn take(&mut self) -> F::Output {
        match std::mem::replace(self, Slot::Taken) {
            Slot::Ready(output) => output,
            _ => panic!("a slot is taken before it is ready"),
        }
    }
}

/// A list of futures, each with a waker that marks it woken, so a poll
/// polls only the woken ones.
struct Slots<F: Future> {
    slots: Vec<Slot<F>>,
    wakers: Vec<Waker>,
    woken: Arc<Woken>,
    ready: usize,
}

/// The slots woken since the last poll, and the waker of the task that
/// polls them.
struct Woken(Mutex<WokenState>);

struct WokenState {
    /// The woken slots, in the order they were woken.
    list: Vec<usize>,
    /// Whether each slot is in `list`.
    listed: Vec<bool>,
    parent: Option<Waker>,
}

/// The waker of one slot.
struct SlotWaker {
    woken: Arc<Woken>,
    index: usize,
}

impl Wake for SlotWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let parent = {
            let mut state = self.woken.lock();
            if !state.listed[self.index] {
                state.listed[self.index] = true;
                state.list.push(self.index);
            }
            state.parent.clone()
        };
        if let Some(parent) = parent {
            parent.wake();
        }
    }
}

impl Woken {
    fn lock(&self) -> std::sync::MutexGuard<'_, WokenState> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl<F: Future> Slots<F> {
    /// Returns the slots of `futures`, each woken for the first poll.
    fn new(futures: impl IntoIterator<Item = F>) -> Self {
        let slots: Vec<Slot<F>> = futures.into_iter().map(Slot::new).collect();
        let count = slots.len();
        let woken = Arc::new(Woken(Mutex::new(WokenState {
            list: (0..count).collect(),
            listed: vec![true; count],
            parent: None,
        })));
        let wakers = (0..count)
            .map(|index| {
                Waker::from(Arc::new(SlotWaker {
                    woken: woken.clone(),
                    index,
                }))
            })
            .collect();
        Slots {
            slots,
            wakers,
            woken,
            ready: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    fn all_ready(&self) -> bool {
        self.ready == self.slots.len()
    }

    /// Polls the woken slots in argument order, each with its own waker.
    /// Returns the index of the first that becomes ready with an output
    /// `decides` accepts, without polling those after it; `None` once the
    /// woken slots are polled.
    fn poll_woken(
        &mut self,
        cx: &mut Context<'_>,
        mut decides: impl FnMut(&F::Output) -> bool,
    ) -> Option<usize> {
        let mut woken = {
            let mut state = self.woken.lock();
            if !state
                .parent
                .as_ref()
                .is_some_and(|parent| parent.will_wake(cx.waker()))
            {
                state.parent = Some(cx.waker().clone());
            }
            let mut list = std::mem::take(&mut state.list);
            for &index in &list {
                state.listed[index] = false;
            }
            list.sort_unstable();
            list
        }
        .into_iter();
        let mut decided = None;
        for index in woken.by_ref() {
            let slot = &mut self.slots[index];
            if !matches!(slot, Slot::Pending(_)) {
                continue;
            }
            let mut slot_cx = Context::from_waker(&self.wakers[index]);
            if !slot.poll(&mut slot_cx) {
                continue;
            }
            self.ready += 1;
            if let Slot::Ready(output) = slot
                && decides(output)
            {
                decided = Some(index);
                break;
            }
        }
        if decided.is_some() {
            return decided;
        }
        // A slot woken while the others were polled is polled again.
        if !self.woken.lock().list.is_empty() {
            cx.waker().wake_by_ref();
        }
        None
    }

    fn take(&mut self, index: usize) -> F::Output {
        self.slots[index].take()
    }

    fn take_all(&mut self) -> Vec<F::Output> {
        self.slots.iter_mut().map(Slot::take).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn select_favors_the_first() {
        let picked = select(Box::pin(async { 1 }), Box::pin(async { 2 })).await;
        assert!(matches!(picked, Either::Left((1, _))));
        let mut slow = std::pin::pin!(async {
            tokio::task::yield_now().await;
            3
        });
        let Either::Right((4, loser)) = select(&mut slow, std::future::ready(4)).await else {
            panic!("the ready future wins");
        };
        assert_eq!(loser.await, 3);
        let futures: [Pin<Box<dyn Future<Output = u8>>>; 2] = [
            Box::pin(std::future::pending()),
            Box::pin(std::future::ready(7)),
        ];
        let (output, index) = select_all(futures).await;
        assert_eq!((output, index), (7, 1));
    }

    #[tokio::test]
    async fn races_any_and_timeouts() {
        let futures: [Pin<Box<dyn Future<Output = u8>>>; 2] = [
            Box::pin(std::future::pending()),
            Box::pin(std::future::ready(3)),
        ];
        assert_eq!(race(futures).await, 3);
        let futures = [
            Box::pin(std::future::ready(Err("a"))) as Pin<Box<dyn Future<Output = Result<u8, _>>>>,
            Box::pin(std::future::ready(Ok(2))),
        ];
        assert_eq!(any(futures).await, Ok(2));
        let failures = ["a", "b"].map(|error| std::future::ready(Err::<u8, _>(error)));
        assert_eq!(any(failures).await.unwrap_err().errors(), ["a", "b"]);
        let late = timeout(
            std::time::Duration::from_millis(5),
            std::future::pending::<()>(),
        )
        .await;
        assert_eq!(late.unwrap_err().name(), "TimeoutError");
        assert_eq!(
            timeout(std::time::Duration::from_secs(5), async { 1 })
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn try_join_all_returns_the_first_error() {
        let futures = [
            Box::pin(async { Ok::<u8, &str>(1) }) as Pin<Box<dyn Future<Output = _>>>,
            Box::pin(async { Err("no") }),
            Box::pin(std::future::pending()),
        ];
        assert_eq!(try_join_all(futures).await, Err("no"));
        assert_eq!(join(async { 1 }, async { "a" }).await, (1, "a"));
        assert_eq!(join_all([1, 2].map(std::future::ready)).await, vec![1, 2]);
    }

    #[tokio::test]
    async fn try_join_all_returns_the_error_that_arrives_first() {
        let (first, first_done) = tokio::sync::oneshot::channel::<Result<u8, &str>>();
        let (second, second_done) = tokio::sync::oneshot::channel::<Result<u8, &str>>();
        let joined = tokio::spawn(try_join_all(
            [first_done, second_done].map(|done| async { done.await.unwrap() }),
        ));
        tokio::task::yield_now().await;
        second.send(Err("second")).unwrap();
        tokio::task::yield_now().await;
        let _ = first.send(Err("first"));
        assert_eq!(joined.await.unwrap(), Err("second"));
    }

    /// A future that counts its polls and is ready once its flag is set.
    struct Counted {
        polls: Arc<std::sync::atomic::AtomicUsize>,
        done: Arc<std::sync::atomic::AtomicBool>,
        waker: Arc<Mutex<Option<Waker>>>,
    }

    impl Future for Counted {
        type Output = ();

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            use std::sync::atomic::Ordering;
            self.polls.fetch_add(1, Ordering::SeqCst);
            if self.done.load(Ordering::SeqCst) {
                return Poll::Ready(());
            }
            *self.waker.lock().unwrap() = Some(cx.waker().clone());
            Poll::Pending
        }
    }

    #[test]
    fn a_large_fan_out_polls_only_what_woke() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        const COUNT: usize = 1000;
        let polls = Arc::new(AtomicUsize::new(0));
        let flags: Vec<_> = (0..COUNT)
            .map(|_| {
                (
                    Arc::new(AtomicBool::new(false)),
                    Arc::new(Mutex::new(None::<Waker>)),
                )
            })
            .collect();
        let futures = flags.iter().map(|(done, waker)| Counted {
            polls: polls.clone(),
            done: done.clone(),
            waker: waker.clone(),
        });
        let mut joined = std::pin::pin!(join_all(futures));
        let parent = Waker::noop();
        let mut cx = Context::from_waker(parent);
        assert!(joined.as_mut().poll(&mut cx).is_pending());
        for (done, waker) in flags.iter().rev() {
            done.store(true, Ordering::SeqCst);
            waker.lock().unwrap().take().unwrap().wake();
            let _ = joined.as_mut().poll(&mut cx);
        }
        // Each future is polled once to start and once when it is woken.
        assert_eq!(polls.load(Ordering::SeqCst), 2 * COUNT);
    }
}
