use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that returns `true` if every item satisfies the predicate.
///
/// Short-circuits on the first non-matching item without consuming the rest.
///
/// Returned by [`PipelineExt::all`](crate::PipelineExt::all).
#[pin_project]
pub struct All<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> All<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        All { inner, func }
    }
}

impl<P: Pipeline, F: FnMut(P::Item) -> bool> Future for All<P, F> {
    type Output = bool;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);
        while let Some(item) = this.inner.as_mut().next(cx) {
            if !(this.func)(item) {
                return Poll::Ready(false);
            }
        }
        match inner_poll {
            Poll::Ready(()) => Poll::Ready(true),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for All<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("All")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
