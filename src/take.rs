use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that yields at most `n` items.
///
/// After `n` items have been yielded, `poll()` immediately returns
/// `Ready(())` and `next()` returns `None`.
///
/// Returned by [`PipelineExt::take`](crate::PipelineExt::take).
#[pin_project]
#[derive(Clone)]
pub struct Take<P> {
    #[pin]
    inner: P,
    remaining: usize,
}

impl<P> Take<P> {
    pub(crate) fn new(inner: P, n: usize) -> Self {
        Take {
            inner,
            remaining: n,
        }
    }
}

impl<P: Pipeline> Pipeline for Take<P> {
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        if *this.remaining == 0 {
            return Poll::Ready(());
        }
        this.inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P::Item> {
        let this = self.project();
        if *this.remaining == 0 {
            return None;
        }
        let item = this.inner.next(cx)?;
        *this.remaining -= 1;
        // When the last item is yielded, schedule a re-poll so the caller
        // discovers poll() -> Ready(()) even though inner isn't exhausted.
        if *this.remaining == 0 {
            cx.waker().wake_by_ref();
        }
        Some(item)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lo, hi) = self.inner.size_hint();
        let lo = lo.min(self.remaining);
        let hi = Some(hi.map_or(self.remaining, |h| h.min(self.remaining)));
        (lo, hi)
    }
}

impl<P: std::fmt::Debug> std::fmt::Debug for Take<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Take")
            .field("inner", &self.inner)
            .field("remaining", &self.remaining)
            .finish_non_exhaustive()
    }
}
