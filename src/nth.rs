use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that returns the item at position `n` (zero-based).
///
/// Short-circuits after consuming exactly `n + 1` items.
///
/// Returned by [`PipelineExt::nth`](crate::PipelineExt::nth).
#[pin_project]
pub struct Nth<P> {
    #[pin]
    inner: P,
    n: usize,
}

impl<P> Nth<P> {
    pub(crate) fn new(inner: P, n: usize) -> Self {
        Nth { inner, n }
    }
}

impl<P: Pipeline> Future for Nth<P> {
    type Output = Option<P::Item>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);
        while let Some(item) = this.inner.as_mut().next(cx) {
            if *this.n == 0 {
                return Poll::Ready(Some(item));
            }
            *this.n -= 1;
        }
        match inner_poll {
            Poll::Ready(()) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<P: std::fmt::Debug> std::fmt::Debug for Nth<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Nth")
            .field("inner", &self.inner)
            .field("n", &self.n)
            .finish_non_exhaustive()
    }
}
