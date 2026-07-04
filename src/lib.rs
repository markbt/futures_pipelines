//! A replacement for [`futures::Stream`] that solves the *subexecutor problem*.
//!
//! ## The problem
//!
//! A stream chain such as `source.buffered(N).then(slow_fn)` stalls the buffered
//! stage whenever `then` is waiting for its current future to complete. This
//! happens because [`Stream::poll_next`] conflates two
//! duties — driving internal futures and delivering items — so a combinator that
//! has nothing to yield simply returns `Poll::Pending` without advancing anything
//! inside it.
//!
//! The problem is described in detail in [Barbara's
//! story](https://rust-lang.github.io/wg-async/vision/submitted_stories/status_quo/barbara_battles_buffered_streams.html).
//!
//! ## The solution: split `poll` from `next`
//!
//! [`Pipeline`] gives each combinator two methods:
//!
//! * **[`poll`](Pipeline::poll)** — drives all internal futures (the
//!   *subexecutor* role). Returns `Poll::Ready(())` only when the pipeline is
//!   fully exhausted.
//! * **[`next`](Pipeline::next)** — retrieves the next already-computed item
//!   without driving any futures.
//!
//! Every combinator that holds buffered futures calls `inner.poll()` at the
//! start of its own `poll()`, unconditionally. This ensures inner stages always
//! make progress regardless of what the outer stage is doing.
//!
//! ## Quick example
//!
//! ```rust,no_run
//! use futures_pipelines::{iter, PipelineExt};
//! use std::time::Duration;
//!
//! # #[tokio::main] async fn main() {
//! iter(1u64..=8)
//!     .then_buffered(3, |v| async move {
//!         tokio::time::sleep(Duration::from_millis(20 * v)).await;
//!         v
//!     })
//!     .then(|v| async move {
//!         tokio::time::sleep(Duration::from_millis(100 * v)).await;
//!         v
//!     })
//!     .drain()
//!     .await;
//! # }
//! ```

use futures::Stream;
use pin_project::pin_project;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::ready;
use std::task::Context;
use std::task::Poll;

/// A pipeline of lazily-produced async items.
///
/// Unlike [`futures::Stream`], `Pipeline` separates two concerns:
///
/// * [`poll`](Pipeline::poll) drives internal futures and signals when the
///   pipeline is completely done.
/// * [`next`](Pipeline::next) retrieves an already-computed item without
///   blocking.
///
/// **Calling convention**: callers must invoke `poll` before each round of
/// `next` calls. Combinators that wrap another pipeline *must* call
/// `inner.poll(cx)` unconditionally at the start of their own `poll` — this
/// is the invariant that prevents the subexecutor problem.
pub trait Pipeline {
    type Item;

    /// Drive all internal futures and report overall completion.
    ///
    /// Returns `Poll::Ready(())` when the pipeline is exhausted: the upstream
    /// source is done *and* every buffered future has settled. Returns
    /// `Poll::Pending` otherwise, having registered any necessary wakers.
    ///
    /// This method does not yield items; it only advances internal state.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()>;

    /// Retrieve the next already-computed item, if one is available.
    ///
    /// Returns `Some(item)` when an item is ready, or `None` when the pipeline
    /// is either not yet ready or fully exhausted. Never drives futures.
    ///
    /// Implementations must call `cx.waker().wake_by_ref()` when returning
    /// `Some`, so that the caller is re-polled to collect subsequent items.
    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item>;
}

/// A pipeline that yields items from a synchronous iterator.
///
/// Created by [`iter`].
#[pin_project]
pub struct Iter<I: Iterator>(Option<I>);

/// Create a pipeline from any value that implements [`IntoIterator`].
///
/// Items are produced synchronously; this is the typical source stage of a
/// pipeline chain.
pub fn iter<II: IntoIterator>(iter: II) -> Iter<II::IntoIter> {
    Iter(Some(iter.into_iter()))
}

impl<I: Iterator> Pipeline for Iter<I> {
    type Item = I::Item;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        match this.0 {
            Some(_) => Poll::Pending,
            None => Poll::Ready(()),
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        if let Some(iter) = this.0 {
            match iter.next() {
                Some(item) => return Some(item),
                None => {
                    *this.0 = None;
                    cx.waker().wake_by_ref();
                }
            }
        }
        None
    }
}

/// A [`Future`] that drives a [`Pipeline`] to completion, discarding all items.
///
/// Returned by [`PipelineExt::drain`].
#[pin_project]
pub struct Drain<P: Pipeline>(#[pin] P);

impl<P: Pipeline> Future for Drain<P> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.0.as_mut().poll(cx);
        while let Some(item) = this.0.as_mut().next(cx) {
            drop(item);
        }
        inner_poll
    }
}

/// Pipeline adaptor that applies an async function to each item sequentially.
///
/// One future is active at a time; the next item is not requested from the
/// inner pipeline until the current future resolves. Results are always
/// delivered in source order.
///
/// Returned by [`PipelineExt::then`].
#[pin_project]
pub struct Then<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    next: Option<Fut::Output>,
}

impl<P, F, Fut> Pipeline for Then<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    type Item = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let next = ready!(curr.poll(cx));
                this.curr.set(None);
                *this.next = Some(next);
                return Poll::Pending;
            } else if this.next.is_none() {
                if let Some(item) = this.inner.as_mut().next(cx) {
                    let fut = (this.func)(item);
                    this.curr.set(Some(fut));
                } else {
                    return inner_poll;
                }
            } else {
                return Poll::Pending;
            }
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let next = this.next.take();
        if next.is_some() {
            cx.waker().wake_by_ref();
        }
        next
    }
}

/// Pipeline adaptor that applies an async function to up to `buffer` items
/// concurrently, preserving source order.
///
/// Unlike [`Then`], several futures may be in-flight simultaneously. Results
/// are collected in source order (via [`FuturesOrdered`](futures::stream::FuturesOrdered))
/// and queued until the downstream stage requests them.
///
/// The inner pipeline is driven via [`Pipeline::poll`] even while a downstream
/// sequential stage is active — this is the core property that eliminates the
/// subexecutor problem.
///
/// Returned by [`PipelineExt::then_buffered`].
#[pin_project]
pub struct ThenBuffered<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: futures::stream::FuturesOrdered<Fut>,
    next: VecDeque<Fut::Output>,
    buffer: usize,
}

impl<P, F, Fut> Pipeline for ThenBuffered<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    type Item = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        while this.next.len() + this.curr.len() < *this.buffer {
            if let Some(item) = this.inner.as_mut().next(cx) {
                let fut = (this.func)(item);
                this.curr.as_mut().push_back(fut);
            } else {
                break;
            }
        }
        while let Poll::Ready(Some(next)) = this.curr.as_mut().poll_next(cx) {
            this.next.push_back(next);
        }
        if this.next.len() > 0 || this.curr.len() > 0 {
            return Poll::Pending;
        } else {
            return inner_poll;
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let next = this.next.pop_front();
        if next.is_some() {
            cx.waker().wake_by_ref();
        }
        next
    }
}

/// Extension methods for all [`Pipeline`] implementors.
pub trait PipelineExt: Pipeline + Sized {
    /// Consume all items, returning a [`Future`] that resolves when the
    /// pipeline is exhausted.
    fn drain(self) -> Drain<Self> {
        Drain(self)
    }

    /// Apply an async function to each item in sequence, one at a time.
    ///
    /// See [`Then`].
    fn then<F, Fut>(self, func: F) -> Then<Self, F, Fut>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future,
    {
        Then {
            inner: self,
            func,
            curr: None,
            next: None,
        }
    }

    /// Apply an async function to each item, running up to `buffer` futures
    /// concurrently and preserving source order.
    ///
    /// See [`ThenBuffered`].
    fn then_buffered<F, Fut>(self, buffer: usize, func: F) -> ThenBuffered<Self, F, Fut>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future,
    {
        ThenBuffered {
            inner: self,
            func,
            curr: Default::default(),
            next: Default::default(),
            buffer,
        }
    }
}

impl<P: Pipeline> PipelineExt for P {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    // Items still in-flight when the source exhausts must be delivered.
    // Uses a buffer equal to the item count so the source is exhausted on the
    // first poll, and staggered sleep durations so that later items remain
    // pending after the first one is consumed.
    #[tokio::test(start_paused = true)]
    async fn test_then_buffered_in_flight_items_delivered() {
        let completed = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&completed);

        iter(0..5usize)
            .then_buffered(5, |v| async move {
                tokio::time::sleep(Duration::from_millis(50 * (v as u64 + 1))).await;
            })
            .then(move |()| {
                let c = Arc::clone(&c);
                async move {
                    c.fetch_add(1, Ordering::Relaxed);
                }
            })
            .drain()
            .await;

        assert_eq!(completed.load(Ordering::Relaxed), 5);
    }

    // Results are delivered in source order, and each buffered future completes
    // at its scheduled time even while the sequential outer stage is active.
    // Because poll() always drives the inner stage, the inner futures are never
    // stalled waiting for the outer stage to ask for its next item.
    #[tokio::test(start_paused = true)]
    async fn test_then_buffered_then_ordering() {
        let results: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let r = Arc::clone(&results);
        let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
        let ml = Arc::clone(&max_late);

        iter(1u64..=8)
            .then_buffered(3, |v| async move {
                let t0 = tokio::time::Instant::now();
                let dur = Duration::from_millis(20 * v);
                tokio::time::sleep(dur).await;
                (v, t0.elapsed().saturating_sub(dur))
            })
            .then(move |(v, late)| {
                let r = Arc::clone(&r);
                let ml = Arc::clone(&ml);
                async move {
                    tokio::time::sleep(Duration::from_millis(100 * v)).await;
                    let mut m = ml.lock().unwrap();
                    *m = (*m).max(late);
                    drop(m);
                    r.lock().unwrap().push(v);
                }
            })
            .drain()
            .await;

        assert_eq!(*results.lock().unwrap(), (1u64..=8).collect::<Vec<_>>());
        assert_eq!(
            *max_late.lock().unwrap(),
            Duration::ZERO,
            "inner stage was not driven promptly during sequential outer stage"
        );
    }
}

#[cfg(test)]
mod stream_tests {
    use futures::stream::{self, StreamExt};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    // Results are in source order, but inner futures complete late: the sequential
    // stage does not drive the inner stage while waiting for its current future,
    // so each buffered future can only deliver its result once the outer stage
    // asks for the next item. This is the stream subexecutor problem.
    #[tokio::test(start_paused = true)]
    async fn test_stream_buffered_then_ordering() {
        let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
        let ml = Arc::clone(&max_late);

        let results: Vec<u64> = stream::iter(1u64..=8)
            .map(|v| async move {
                let t0 = tokio::time::Instant::now();
                let dur = Duration::from_millis(20 * v);
                tokio::time::sleep(dur).await;
                (v, t0.elapsed().saturating_sub(dur))
            })
            .buffered(3)
            .then(move |(v, late)| {
                let ml = Arc::clone(&ml);
                async move {
                    tokio::time::sleep(Duration::from_millis(100 * v)).await;
                    let mut m = ml.lock().unwrap();
                    *m = (*m).max(late);
                    drop(m);
                    v
                }
            })
            .collect()
            .await;

        assert_eq!(results, (1u64..=8).collect::<Vec<_>>());
        // Item 2's sleep (40 ms) fires while B1 runs (100 ms starting at t=20 ms),
        // so its continuation is delayed until t=120 ms — 80 ms late. Later items
        // are delayed by hundreds of milliseconds more.
        assert!(
            *max_late.lock().unwrap() >= Duration::from_millis(50),
            "expected stream to exhibit subexecutor problem"
        );
    }
}
