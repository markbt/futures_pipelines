use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that caches exhaustion: once `poll` returns
/// `Poll::Ready(())`, subsequent calls to `poll` return `Poll::Ready(())`
/// immediately without driving the inner pipeline.
///
/// Returned by [`PipelineExt::fuse`](crate::PipelineExt::fuse).
#[pin_project]
#[derive(Clone)]
pub struct Fuse<P> {
    #[pin]
    inner: P,
    done: bool,
}

impl<P> Fuse<P> {
    pub(crate) fn new(inner: P) -> Self {
        Fuse { inner, done: false }
    }
}

impl<P: Pipeline> Pipeline for Fuse<P> {
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        if *this.done {
            return Poll::Ready(());
        }
        let result = this.inner.poll(cx);
        if result.is_ready() {
            *this.done = true;
        }
        result
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P::Item> {
        let this = self.project();
        if *this.done {
            return None;
        }
        this.inner.next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            (0, Some(0))
        } else {
            self.inner.size_hint()
        }
    }
}

impl<P: std::fmt::Debug> std::fmt::Debug for Fuse<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fuse")
            .field("inner", &self.inner)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}
