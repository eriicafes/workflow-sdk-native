//! Deterministic combinators for workflow code.
//!
//! A replay must reach the same commands in the same order every time, so
//! these poll their futures in argument order on every poll, and `select`
//! favors the first ready future. `futures::select!` picks at random, and
//! `tokio::spawn` runs code outside the replay: workflow code uses these
//! instead. They are ordinary futures, so they work outside workflow code
//! too.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// One of two values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Either<A, B> {
    /// The first future's.
    Left(A),
    /// The second future's.
    Right(B),
}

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
    let mut slots: Vec<Slot<F>> = futures.into_iter().map(Slot::new).collect();
    std::future::poll_fn(|cx| {
        let mut ready = true;
        for slot in &mut slots {
            ready &= slot.poll(cx);
        }
        if ready {
            Poll::Ready(slots.iter_mut().map(Slot::take).collect())
        } else {
            Poll::Pending
        }
    })
    .await
}

/// Waits for every future and returns their values in order, or the first
/// error in argument order once it is known. Futures that are still
/// pending when one fails are dropped.
pub async fn try_join_all<T, E, F: Future<Output = Result<T, E>>>(
    futures: impl IntoIterator<Item = F>,
) -> Result<Vec<T>, E> {
    let mut slots: Vec<Slot<F>> = futures.into_iter().map(Slot::new).collect();
    std::future::poll_fn(|cx| {
        let mut ready = true;
        for slot in &mut slots {
            if slot.poll(cx) {
                if let Some(Err(_)) = slot.output() {
                    let Err(error) = slot.take() else {
                        unreachable!("the output is an error")
                    };
                    return Poll::Ready(Err(error));
                }
            } else {
                ready = false;
            }
        }
        if ready {
            Poll::Ready(Ok(slots
                .iter_mut()
                .map(|slot| match slot.take() {
                    Ok(value) => value,
                    Err(_) => unreachable!("errors returned already"),
                })
                .collect()))
        } else {
            Poll::Pending
        }
    })
    .await
}

/// Waits for the first of two futures, favoring the first when both are
/// ready, and drops the other.
pub async fn select<A: Future, B: Future>(a: A, b: B) -> Either<A::Output, B::Output> {
    let mut a = Box::pin(a);
    let mut b = Box::pin(b);
    std::future::poll_fn(|cx| {
        if let Poll::Ready(output) = a.as_mut().poll(cx) {
            return Poll::Ready(Either::Left(output));
        }
        if let Poll::Ready(output) = b.as_mut().poll(cx) {
            return Poll::Ready(Either::Right(output));
        }
        Poll::Pending
    })
    .await
}

/// Waits for the first ready future, in argument order, and returns its
/// output and index. The others are dropped.
///
/// # Panics
///
/// When `futures` is empty.
pub async fn select_all<F: Future>(futures: impl IntoIterator<Item = F>) -> (F::Output, usize) {
    let mut futures: Vec<Pin<Box<F>>> = futures.into_iter().map(Box::pin).collect();
    assert!(!futures.is_empty(), "select_all of no futures");
    std::future::poll_fn(|cx| {
        for (index, future) in futures.iter_mut().enumerate() {
            if let Poll::Ready(output) = future.as_mut().poll(cx) {
                return Poll::Ready((output, index));
            }
        }
        Poll::Pending
    })
    .await
}

/// Waits for the first ready future, in argument order, and returns its
/// output, as JavaScript's `Promise.race` does. The others are dropped: a
/// step one of them awaits keeps running unless it took an
/// [`AbortSignal`](crate::AbortSignal) that is aborted, as
/// [`abort_scope`](crate::abort_scope) aborts its signal.
///
/// # Panics
///
/// When `futures` is empty.
pub async fn race<F: Future>(futures: impl IntoIterator<Item = F>) -> F::Output {
    select_all(futures).await.0
}

/// Waits for the first future that succeeds, in argument order once
/// several are ready, and returns its value, as JavaScript's `Promise.any`
/// does; the others are dropped. When every future fails, returns their
/// errors in argument order.
pub async fn any<T, E, F: Future<Output = Result<T, E>>>(
    futures: impl IntoIterator<Item = F>,
) -> Result<T, Vec<E>> {
    let mut slots: Vec<Slot<F>> = futures.into_iter().map(Slot::new).collect();
    std::future::poll_fn(|cx| {
        let mut ready = true;
        for slot in &mut slots {
            if slot.poll(cx) {
                if let Some(Ok(_)) = slot.output() {
                    let Ok(value) = slot.take() else {
                        unreachable!("the output is a value")
                    };
                    return Poll::Ready(Ok(value));
                }
            } else {
                ready = false;
            }
        }
        if ready {
            Poll::Ready(Err(slots
                .iter_mut()
                .map(|slot| match slot.take() {
                    Err(error) => error,
                    Ok(_) => unreachable!("values returned already"),
                })
                .collect()))
        } else {
            Poll::Pending
        }
    })
    .await
}

/// Waits for `future` at most `duration`: its output, or a `TimeoutError`
/// once `duration` passed first. In workflow code the wait is a durable
/// timer, so every replay times out at the same point. The future is
/// dropped when it times out; to stop a step it awaits, hand the step an
/// [`AbortSignal::timeout`](crate::AbortSignal::timeout) instead.
pub async fn timeout<F: std::future::IntoFuture>(
    duration: std::time::Duration,
    future: F,
) -> Result<F::Output, crate::Error> {
    match select(future.into_future(), crate::sleep(duration)).await {
        Either::Left(output) => Ok(output),
        Either::Right(()) => Err(crate::Error::named(
            "TimeoutError",
            format!("The operation timed out after {}ms", duration.as_millis()),
        )),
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

    fn output(&self) -> Option<&F::Output> {
        match self {
            Slot::Ready(output) => Some(output),
            _ => None,
        }
    }

    fn take(&mut self) -> F::Output {
        match std::mem::replace(self, Slot::Taken) {
            Slot::Ready(output) => output,
            _ => panic!("a slot is taken before it is ready"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn select_favors_the_first() {
        let picked = select(async { 1 }, async { 2 }).await;
        assert_eq!(picked, Either::Left(1));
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
        assert_eq!(any(failures).await, Err(vec!["a", "b"]));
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
}
