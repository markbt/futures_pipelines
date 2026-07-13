use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

/// Pipeline adaptor that groups items into `Vec`s of at most `max` items, but
/// flushes a partial batch if `dur` elapses without it filling up.
///
/// A batch is emitted when it reaches `max`, when `dur` passes since its first
/// item, or when the source is exhausted (final partial batch). The inner
/// pipeline is driven via [`Pipeline::poll`] on every poll, so a buffered
/// producer upstream stays timely.
///
/// Returned by
/// [`PipelineTokioExt::chunks_timeout`](crate::tokio::PipelineTokioExt::chunks_timeout).
#[pin_project]
pub struct ChunksTimeout<P>
where
    P: Pipeline,
{
    #[pin]
    inner: P,
    #[pin]
    delay: ::tokio::time::Sleep,
    dur: Duration,
    max: usize,
    buf: Vec<P::Item>,
    // The batch ready for delivery (at most one in flight; we stop accumulating
    // while it waits to be drained).
    ready: Option<Vec<P::Item>>,
    inner_done: bool,
}

impl<P> ChunksTimeout<P>
where
    P: Pipeline,
{
    pub(crate) fn new(inner: P, max: usize, dur: Duration) -> Self {
        assert!(max > 0, "chunk size must be greater than zero");
        ChunksTimeout {
            inner,
            delay: ::tokio::time::sleep(dur),
            dur,
            max,
            buf: Vec::new(),
            ready: None,
            inner_done: false,
        }
    }
}

impl<P> Pipeline for ChunksTimeout<P>
where
    P: Pipeline,
{
    type Item = Vec<P::Item>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        // Always drive inner (keeps its futures alive), even while a batch is
        // buffered — only *pulling* items pauses until the batch is drained.
        if !*this.inner_done {
            if this.inner.as_mut().poll(cx).is_ready() {
                *this.inner_done = true;
            }
            if this.ready.is_none() {
                while this.buf.len() < *this.max {
                    if let Some(item) = this.inner.as_mut().next(cx) {
                        if this.buf.is_empty() {
                            // First item of a new batch: arm the flush timer.
                            this.delay
                                .as_mut()
                                .reset(::tokio::time::Instant::now() + *this.dur);
                        }
                        this.buf.push(item);
                    } else {
                        break;
                    }
                }
            }
        }

        // Flush when the batch is full, the source is done, or (only then, so we
        // poll the timer lazily) the flush window has elapsed for a partial batch.
        if this.ready.is_none()
            && (this.buf.len() >= *this.max
                || (*this.inner_done && !this.buf.is_empty())
                || (!this.buf.is_empty() && this.delay.as_mut().poll(cx).is_ready()))
        {
            *this.ready = Some(mem::take(this.buf));
        }

        if this.ready.is_some() {
            return Poll::Pending;
        }
        if *this.inner_done && this.buf.is_empty() {
            return Poll::Ready(());
        }
        Poll::Pending
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let batch = this.ready.take();
        if batch.is_some() {
            cx.waker().wake_by_ref();
        }
        batch
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Batching is time-dependent; only the already-formed batch is certain.
        (self.ready.is_some() as usize, None)
    }
}

impl<P> std::fmt::Debug for ChunksTimeout<P>
where
    P: Pipeline + std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunksTimeout")
            .field("inner", &self.inner)
            .field("dur", &self.dur)
            .field("max", &self.max)
            .field("inner_done", &self.inner_done)
            .field("buffered", &self.buf.len())
            .finish_non_exhaustive()
    }
}
