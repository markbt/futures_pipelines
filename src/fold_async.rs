use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// A [`Future`] that folds all pipeline items into an accumulator using an
/// async accumulator function, one item at a time.
///
/// Unlike [`Fold`](crate::Fold), `func` returns a future; the next
/// item is not pulled until the current accumulation step resolves. The
/// inner pipeline is still driven on every `poll()` so it makes progress
/// while the accumulator future is in flight.
///
/// Returned by [`PipelineExt::fold_async`](crate::PipelineExt::fold_async).
#[pin_project]
pub struct FoldAsync<P, B, F, Fut> {
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    acc: Option<B>,
}

impl<P, B, F, Fut> FoldAsync<P, B, F, Fut> {
    pub(crate) fn new(inner: P, init: B, func: F) -> Self {
        FoldAsync {
            inner,
            func,
            curr: None,
            acc: Some(init),
        }
    }
}

impl<P, B, F, Fut> Future for FoldAsync<P, B, F, Fut>
where
    P: Pipeline,
    F: FnMut(B, P::Item) -> Fut,
    Fut: Future<Output = B>,
{
    type Output = B;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let result = ready!(curr.poll(cx));
                this.curr.set(None);
                *this.acc = Some(result);
            } else if let Some(item) = this.inner.as_mut().next(cx) {
                let acc = this.acc.take().expect("FoldAsync polled after completion");
                this.curr.set(Some((this.func)(acc, item)));
            } else if inner_poll.is_ready() {
                return Poll::Ready(this.acc.take().expect("FoldAsync polled after completion"));
            } else {
                return Poll::Pending;
            }
        }
    }
}

impl<P: std::fmt::Debug, B, F, Fut> std::fmt::Debug for FoldAsync<P, B, F, Fut> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FoldAsync")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
