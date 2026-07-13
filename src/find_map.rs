use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that applies a function to each item and returns the first
/// `Some` result.
///
/// Short-circuits on the first `Some` without consuming the rest.
///
/// Returned by [`PipelineExt::find_map`](crate::PipelineExt::find_map).
#[pin_project]
pub struct FindMap<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> FindMap<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        FindMap { inner, func }
    }
}

impl<P: Pipeline, B, F: FnMut(P::Item) -> Option<B>> Future for FindMap<P, F> {
    type Output = Option<B>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);
        while let Some(item) = this.inner.as_mut().next(cx) {
            if let Some(mapped) = (this.func)(item) {
                return Poll::Ready(Some(mapped));
            }
        }
        match inner_poll {
            Poll::Ready(()) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for FindMap<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FindMap")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
