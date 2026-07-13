use crate::Pipeline;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that drives a [`TryPipeline`](crate::TryPipeline) until its next
/// item is available and resolves to it.
///
/// Resolves to `Ok(Some(v))` for the next `Ok` value, `Err(e)` for the next
/// `Err` (the error is surfaced, not stored — the pipeline is left otherwise
/// intact and can be polled again), or `Ok(None)` when the pipeline is
/// exhausted.
///
/// Requires the pipeline to be [`Unpin`]. A non-`Unpin` pipeline (e.g. one
/// holding an in-flight future, like `and_then`) can be made `Unpin` with
/// [`boxed`](crate::PipelineExt::boxed) / [`boxed_local`](crate::PipelineExt::boxed_local),
/// since `Pin<Box<_>>` is always `Unpin`.
///
/// Returned by [`TryPipelineExt::try_next`](crate::TryPipelineExt::try_next).
pub struct TryNext<'a, P: ?Sized> {
    inner: &'a mut P,
}

impl<'a, P: ?Sized> TryNext<'a, P> {
    pub(crate) fn new(inner: &'a mut P) -> Self {
        TryNext { inner }
    }
}

impl<P, T, E> Future for TryNext<'_, P>
where
    P: Pipeline<Item = Result<T, E>> + Unpin + ?Sized,
{
    type Output = Result<Option<T>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        // Drive first, then take one item — the standard calling convention.
        let inner_poll = Pin::new(&mut *this.inner).poll(cx);
        match Pin::new(&mut *this.inner).next(cx) {
            Some(Ok(v)) => Poll::Ready(Ok(Some(v))),
            Some(Err(e)) => Poll::Ready(Err(e)),
            None if inner_poll.is_ready() => Poll::Ready(Ok(None)),
            None => Poll::Pending,
        }
    }
}

impl<P: ?Sized> std::fmt::Debug for TryNext<'_, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryNext").finish_non_exhaustive()
    }
}
