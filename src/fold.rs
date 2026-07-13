use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that folds all pipeline items into an accumulator.
///
/// Returned by [`PipelineExt::fold`](crate::PipelineExt::fold).
#[pin_project]
pub struct Fold<P, B, F> {
    #[pin]
    inner: P,
    acc: Option<B>,
    func: F,
}

impl<P, B, F> Fold<P, B, F> {
    pub(crate) fn new(inner: P, init: B, func: F) -> Self {
        Fold {
            inner,
            acc: Some(init),
            func,
        }
    }
}

impl<P: Pipeline, B, F: FnMut(B, P::Item) -> B> Future for Fold<P, B, F> {
    type Output = B;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);
        while let Some(item) = this.inner.as_mut().next(cx) {
            let acc = this.acc.take().unwrap();
            *this.acc = Some((this.func)(acc, item));
        }
        match inner_poll {
            Poll::Ready(()) => Poll::Ready(this.acc.take().expect("Fold polled after completion")),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<P: std::fmt::Debug, B, F> std::fmt::Debug for Fold<P, B, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fold")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
