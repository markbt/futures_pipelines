use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that returns the index of the first item satisfying the
/// predicate.
///
/// Short-circuits on the first match without consuming the rest.
///
/// Returned by [`PipelineExt::position`](crate::ext::PipelineExt::position).
#[pin_project]
pub struct Position<P, F> {
    #[pin]
    inner: P,
    func: F,
    index: usize,
}

impl<P, F> Position<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        Position {
            inner,
            func,
            index: 0,
        }
    }
}

impl<P: Pipeline, F: FnMut(&P::Item) -> bool> Future for Position<P, F> {
    type Output = Option<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);
        while let Some(item) = this.inner.as_mut().next(cx) {
            let i = *this.index;
            *this.index += 1;
            if (this.func)(&item) {
                return Poll::Ready(Some(i));
            }
        }
        match inner_poll {
            Poll::Ready(()) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
