use crate::Pipeline;
use futures_util::Stream;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Adapts a [`Pipeline`] into a [`futures::Stream`](futures_util::Stream).
///
/// `poll_next()` always calls `inner.poll(cx)` before checking `inner.next(cx)`,
/// so the wrapped pipeline's own subexecutor correctness is preserved: as
/// long as *this* `Stream` keeps getting polled, the pipeline's internal
/// futures keep advancing. That guarantee doesn't extend past this bridge,
/// though — if this `Stream` is itself wrapped by a subexecutor-unsafe
/// `Stream` combinator (or handed to external code that just doesn't poll
/// it promptly), the pipeline can stall exactly like a plain stream would.
#[cfg_attr(
    feature = "tokio",
    doc = "The [`into_stream_spawned`](crate::tokio::PipelineTokioExt::into_stream_spawned)"
)]
#[cfg_attr(not(feature = "tokio"), doc = "The `into_stream_spawned`")]
/// variant (behind the `tokio` feature)
/// closes this gap by running the pipeline on an independent task,
/// decoupling driving from consumption entirely.
///
/// Returned by [`PipelineExt::into_stream`](crate::PipelineExt::into_stream).
#[pin_project]
pub struct IntoStream<P> {
    #[pin]
    pub(crate) inner: P,
}

impl<P: Pipeline> Stream for IntoStream<P> {
    type Item = P::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let ready = this.inner.as_mut().poll(cx);
        if let Some(item) = this.inner.as_mut().next(cx) {
            return Poll::Ready(Some(item));
        }
        match ready {
            Poll::Ready(()) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<P: std::fmt::Debug> std::fmt::Debug for IntoStream<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IntoStream")
            .field("inner", &self.inner)
            .finish()
    }
}
