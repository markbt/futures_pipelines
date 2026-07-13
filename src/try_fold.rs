use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that folds the `Ok` values of a [`TryPipeline`](crate::TryPipeline)
/// into an accumulator, short-circuiting on the first error.
///
/// The fold stops and resolves to `Err(e)` as soon as either the pipeline yields
/// an `Err` item or the accumulator function returns `Err`; the rest of the
/// pipeline is left undriven and dropped. If the pipeline is exhausted without
/// error, it resolves to `Ok(acc)`.
///
/// Returned by [`TryPipelineExt::try_fold`](crate::TryPipelineExt::try_fold).
#[pin_project]
pub struct TryFold<P, B, F> {
    #[pin]
    inner: P,
    acc: Option<B>,
    func: F,
}

impl<P, B, F> TryFold<P, B, F> {
    pub(crate) fn new(inner: P, init: B, func: F) -> Self {
        TryFold {
            inner,
            acc: Some(init),
            func,
        }
    }
}

impl<P, T, E, B, F> Future for TryFold<P, B, F>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(B, T) -> Result<B, E>,
{
    type Output = Result<B, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);
        while let Some(item) = this.inner.as_mut().next(cx) {
            match item {
                Ok(v) => {
                    let acc = this.acc.take().expect("TryFold polled after completion");
                    match (this.func)(acc, v) {
                        Ok(b) => *this.acc = Some(b),
                        // Accumulator error: short-circuit, abandoning the rest.
                        Err(e) => return Poll::Ready(Err(e)),
                    }
                }
                // Stream error: short-circuit, abandoning the rest.
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
        match inner_poll {
            Poll::Ready(()) => Poll::Ready(Ok(this
                .acc
                .take()
                .expect("TryFold polled after completion"))),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<P: std::fmt::Debug, B, F> std::fmt::Debug for TryFold<P, B, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryFold")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
