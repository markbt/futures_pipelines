use crate::{Elapsed, Pipeline};
use ::tokio::time::{Instant, Sleep};
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

/// Pipeline adaptor that yields `Err(Elapsed)` whenever an item fails to arrive
/// within a fixed duration of the previous one (or of the start).
///
/// Each item is wrapped as `Ok(item)`; a gap longer than `dur` produces a single
/// `Err(Elapsed)` and the pipeline keeps going (the deadline is rearmed). Because
/// the item type is `Result<_, Elapsed>`, the output is a
/// [`TryPipeline`](crate::TryPipeline) — `.timeout(d).map_ok(..).try_collect()`
/// composes with the fallible layer.
///
/// Returned by [`PipelineTokioExt::timeout`](crate::tokio::PipelineTokioExt::timeout).
#[pin_project]
pub struct Timeout<P>
where
    P: Pipeline,
{
    #[pin]
    inner: P,
    #[pin]
    delay: Sleep,
    dur: Duration,
    next: Option<Result<P::Item, Elapsed>>,
    done: bool,
}

impl<P> Timeout<P>
where
    P: Pipeline,
{
    pub(crate) fn new(inner: P, dur: Duration) -> Self {
        Timeout {
            inner,
            delay: ::tokio::time::sleep(dur),
            dur,
            next: None,
            done: false,
        }
    }
}

impl<P> Pipeline for Timeout<P>
where
    P: Pipeline,
{
    type Item = Result<P::Item, Elapsed>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if *this.done {
            return Poll::Ready(());
        }
        let inner_poll = this.inner.as_mut().poll(cx);

        // Hold a buffered output until it is drained; don't time out meanwhile.
        if this.next.is_some() {
            return Poll::Pending;
        }

        if let Some(item) = this.inner.as_mut().next(cx) {
            *this.next = Some(Ok(item));
            this.delay.as_mut().reset(Instant::now() + *this.dur);
            return Poll::Pending;
        }

        // No item available. If the source is exhausted, so are we (no trailing
        // timeout error).
        if inner_poll.is_ready() {
            *this.done = true;
            return Poll::Ready(());
        }

        // Otherwise race the gap deadline.
        if this.delay.as_mut().poll(cx).is_ready() {
            *this.next = Some(Err(Elapsed::new()));
            this.delay.as_mut().reset(Instant::now() + *this.dur);
            return Poll::Pending;
        }

        Poll::Pending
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
        // Timeout errors can add an unbounded number of extra items; only a
        // completed timeout has a known (empty) tail.
        if self.done {
            (0, Some(0))
        } else {
            (0, None)
        }
    }
}

impl<P> std::fmt::Debug for Timeout<P>
where
    P: Pipeline + std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Timeout")
            .field("inner", &self.inner)
            .field("dur", &self.dur)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}
