use crate::Pipeline;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that drives a [`Pipeline`] until its next item is available and
/// resolves to it.
///
/// Resolves to `Some(item)` for the next item, or `None` once the pipeline is
/// exhausted. This is the manual, one-item-at-a-time consumer — the analogue of
/// [`futures::StreamExt::next`](futures_util::StreamExt::next) — for when a
/// terminal like [`collect`](crate::PipelineExt::collect) or
/// [`drain`](crate::PipelineExt::drain) is too coarse. It correctly follows the
/// `poll`-then-`next` calling convention, so a `None` from the underlying
/// [`Pipeline::next`] while internal futures are still settling parks the task
/// rather than reporting a spurious end-of-stream.
///
/// Requires the pipeline to be [`Unpin`]. A non-`Unpin` pipeline (e.g. one
/// holding an in-flight future, like `then`) can be made `Unpin` with
/// [`boxed`](crate::PipelineExt::boxed) / [`boxed_local`](crate::PipelineExt::boxed_local),
/// since `Pin<Box<_>>` is always `Unpin`.
///
/// Returned by [`PipelineExt::next`](crate::PipelineExt::next).
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Next<'a, P: ?Sized> {
    inner: &'a mut P,
}

impl<'a, P: ?Sized> Next<'a, P> {
    pub(crate) fn new(inner: &'a mut P) -> Self {
        Next { inner }
    }
}

impl<P> Future for Next<'_, P>
where
    P: Pipeline + Unpin + ?Sized,
{
    type Output = Option<P::Item>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        // Drive first, then take one item — the standard calling convention.
        let inner_poll = Pin::new(&mut *this.inner).poll(cx);
        match Pin::new(&mut *this.inner).next(cx) {
            Some(item) => Poll::Ready(Some(item)),
            None if inner_poll.is_ready() => Poll::Ready(None),
            None => Poll::Pending,
        }
    }
}

impl<P: ?Sized> std::fmt::Debug for Next<'_, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Next").finish_non_exhaustive()
    }
}
