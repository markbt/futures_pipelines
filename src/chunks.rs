use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that groups items into chunks of at most `size` items.
///
/// Each call to `next` yields a `Vec` of exactly `size` items, except
/// possibly the last chunk, which may be smaller if the source is exhausted
/// before a full chunk is assembled.
///
/// Returned by [`PipelineExt::chunks`](crate::PipelineExt::chunks).
#[pin_project]
pub struct Chunks<P: Pipeline> {
    #[pin]
    inner: P,
    size: usize,
    buf: Vec<P::Item>,
    inner_done: bool,
}

impl<P: Pipeline> Chunks<P> {
    pub(crate) fn new(inner: P, size: usize) -> Self {
        assert!(size > 0, "chunk size must be greater than zero");
        Chunks {
            inner,
            size,
            buf: Vec::new(),
            inner_done: false,
        }
    }
}

impl<P: Pipeline> Pipeline for Chunks<P> {
    type Item = Vec<P::Item>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if !*this.inner_done {
            let inner_poll = this.inner.as_mut().poll(cx);
            if inner_poll.is_ready() {
                *this.inner_done = true;
            }
            while this.buf.len() < *this.size {
                if let Some(item) = this.inner.as_mut().next(cx) {
                    this.buf.push(item);
                } else {
                    break;
                }
            }
        }

        // Don't wake_by_ref() here: waking belongs to next() (only when it
        // actually returns Some, see below). A downstream sequential stage
        // may leave a full or final chunk undrained for a while by design —
        // waking unconditionally here would busy-loop forever waiting for
        // that drain, starving paused-time clocks of any advancement.
        if this.buf.len() >= *this.size || (*this.inner_done && !this.buf.is_empty()) {
            return Poll::Pending;
        }
        if *this.inner_done {
            return Poll::Ready(());
        }
        Poll::Pending
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Vec<P::Item>> {
        let this = self.project();
        if this.buf.len() >= *this.size {
            let chunk: Vec<_> = this.buf.drain(..*this.size).collect();
            cx.waker().wake_by_ref();
            Some(chunk)
        } else if *this.inner_done && !this.buf.is_empty() {
            let chunk: Vec<_> = this.buf.drain(..).collect();
            cx.waker().wake_by_ref();
            Some(chunk)
        } else {
            None
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lo, hi) = self.inner.size_hint();
        let buffered = self.buf.len();
        let size = self.size;
        // Lower bound: only complete chunks are guaranteed, since the final
        // partial chunk is emitted only once the source is exhausted.
        let lo = lo.saturating_add(buffered) / size;
        // Upper bound: every item ends up in some chunk, so round up.
        let hi = hi.map(|h| {
            let total = h.saturating_add(buffered);
            total / size + (total % size != 0) as usize
        });
        (lo, hi)
    }
}

impl<P> std::fmt::Debug for Chunks<P>
where
    P: Pipeline + std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Chunks")
            .field("inner", &self.inner)
            .field("size", &self.size)
            .field("inner_done", &self.inner_done)
            .field("buffered", &self.buf.len())
            .finish_non_exhaustive()
    }
}

impl<P> Clone for Chunks<P>
where
    P: Pipeline + Clone,
    P::Item: Clone,
{
    fn clone(&self) -> Self {
        Chunks {
            inner: self.inner.clone(),
            size: self.size,
            buf: self.buf.clone(),
            inner_done: self.inner_done,
        }
    }
}
