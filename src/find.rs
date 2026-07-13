use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that returns the first item satisfying the predicate.
///
/// Short-circuits on the first match without consuming the rest.
///
/// Returned by [`PipelineExt::find`](crate::PipelineExt::find).
#[pin_project]
pub struct Find<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> Find<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        Find { inner, func }
    }
}

impl<P: Pipeline, F: FnMut(&P::Item) -> bool> Future for Find<P, F> {
    type Output = Option<P::Item>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);
        while let Some(item) = this.inner.as_mut().next(cx) {
            if (this.func)(&item) {
                return Poll::Ready(Some(item));
            }
        }
        match inner_poll {
            Poll::Ready(()) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for Find<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Find")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
