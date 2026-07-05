use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that returns `true` if any item satisfies the predicate.
///
/// Short-circuits on the first matching item without consuming the rest.
///
/// Returned by [`PipelineExt::any`](crate::ext::PipelineExt::any).
#[pin_project]
pub struct Any<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> Any<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        Any { inner, func }
    }
}

impl<P: Pipeline, F: FnMut(P::Item) -> bool> Future for Any<P, F> {
    type Output = bool;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);
        while let Some(item) = this.inner.as_mut().next(cx) {
            if (this.func)(item) {
                return Poll::Ready(true);
            }
        }
        match inner_poll {
            Poll::Ready(()) => Poll::Ready(false),
            Poll::Pending => Poll::Pending,
        }
    }
}
