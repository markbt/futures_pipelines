use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

/// Pipeline adaptor that enforces a minimum delay between delivered items.
///
/// The first item is delivered as soon as it is available; each subsequent item
/// is held until at least `dur` has passed since the previous one. The inner
/// pipeline is driven via [`Pipeline::poll`] every poll, so an upstream buffered
/// producer keeps making progress while items are being paced out.
///
/// Returned by [`PipelineTokioExt::throttle`](crate::tokio::PipelineTokioExt::throttle).
#[pin_project]
pub struct Throttle<P>
where
    P: Pipeline,
{
    #[pin]
    inner: P,
    // The earliest instant at which the next item may be delivered.
    #[pin]
    gate: ::tokio::time::Sleep,
    dur: Duration,
    next: Option<P::Item>,
}

impl<P> Throttle<P>
where
    P: Pipeline,
{
    pub(crate) fn new(inner: P, dur: Duration) -> Self {
        Throttle {
            inner,
            // Start already elapsed so the first item passes immediately.
            gate: ::tokio::time::sleep(Duration::ZERO),
            dur,
            next: None,
        }
    }
}

impl<P> Pipeline for Throttle<P>
where
    P: Pipeline,
{
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        // Hold a buffered item until it is drained.
        if this.next.is_some() {
            return Poll::Pending;
        }

        // Wait for the pacing gate to open.
        if this.gate.as_mut().poll(cx).is_pending() {
            // If the source is already exhausted there is nothing left to pace.
            return if inner_poll.is_ready() {
                Poll::Ready(())
            } else {
                Poll::Pending
            };
        }

        // Gate open: take the next item and close the gate for `dur`.
        if let Some(item) = this.inner.as_mut().next(cx) {
            *this.next = Some(item);
            this.gate
                .as_mut()
                .reset(::tokio::time::Instant::now() + *this.dur);
            return Poll::Pending;
        }

        if inner_poll.is_ready() {
            Poll::Ready(())
        } else {
            Poll::Pending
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

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Throttling only delays items, it doesn't add or drop any.
        let extra = self.next.is_some() as usize;
        let (lo, hi) = self.inner.size_hint();
        (
            lo.saturating_add(extra),
            hi.map(|h| h.saturating_add(extra)),
        )
    }
}

impl<P> std::fmt::Debug for Throttle<P>
where
    P: Pipeline + std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Throttle")
            .field("inner", &self.inner)
            .field("dur", &self.dur)
            .finish_non_exhaustive()
    }
}
