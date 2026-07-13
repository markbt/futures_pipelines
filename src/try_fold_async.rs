use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// A [`Future`] that folds the `Ok` values of a [`TryPipeline`](crate::TryPipeline)
/// into an accumulator using an async accumulator function, short-circuiting on
/// the first error.
///
/// Like [`FoldAsync`](crate::FoldAsync), `func` returns a future and
/// the next item is not pulled until the current step resolves; the inner
/// pipeline is still driven on every `poll()`. The fold resolves to `Err(e)` as
/// soon as either the pipeline yields an `Err` item or an accumulator future
/// resolves to `Err`, abandoning the rest.
///
/// Returned by
/// [`TryPipelineExt::try_fold_async`](crate::TryPipelineExt::try_fold_async).
#[pin_project]
pub struct TryFoldAsync<P, B, F, Fut> {
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    acc: Option<B>,
}

impl<P, B, F, Fut> TryFoldAsync<P, B, F, Fut> {
    pub(crate) fn new(inner: P, init: B, func: F) -> Self {
        TryFoldAsync {
            inner,
            func,
            curr: None,
            acc: Some(init),
        }
    }
}

impl<P, T, E, B, F, Fut> Future for TryFoldAsync<P, B, F, Fut>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(B, T) -> Fut,
    Fut: Future<Output = Result<B, E>>,
{
    type Output = Result<B, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                match ready!(curr.poll(cx)) {
                    Ok(b) => {
                        this.curr.set(None);
                        *this.acc = Some(b);
                    }
                    // Accumulator error: short-circuit, abandoning the rest.
                    Err(e) => return Poll::Ready(Err(e)),
                }
            } else if let Some(item) = this.inner.as_mut().next(cx) {
                match item {
                    Ok(v) => {
                        let acc = this
                            .acc
                            .take()
                            .expect("TryFoldAsync polled after completion");
                        this.curr.set(Some((this.func)(acc, v)));
                    }
                    // Stream error: short-circuit, abandoning the rest.
                    Err(e) => return Poll::Ready(Err(e)),
                }
            } else if inner_poll.is_ready() {
                return Poll::Ready(Ok(this
                    .acc
                    .take()
                    .expect("TryFoldAsync polled after completion")));
            } else {
                return Poll::Pending;
            }
        }
    }
}

impl<P: std::fmt::Debug, B, F, Fut> std::fmt::Debug for TryFoldAsync<P, B, F, Fut> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryFoldAsync")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
