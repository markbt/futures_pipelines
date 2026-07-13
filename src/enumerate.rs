use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that yields `(index, item)` pairs, starting from 0.
///
/// Returned by [`PipelineExt::enumerate`](crate::PipelineExt::enumerate).
#[pin_project]
#[derive(Clone)]
pub struct Enumerate<P> {
    #[pin]
    inner: P,
    index: usize,
}

impl<P> Enumerate<P> {
    pub(crate) fn new(inner: P) -> Self {
        Enumerate { inner, index: 0 }
    }
}

impl<P: Pipeline> Pipeline for Enumerate<P> {
    type Item = (usize, P::Item);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<(usize, P::Item)> {
        let this = self.project();
        this.inner.next(cx).map(|item| {
            let i = *this.index;
            *this.index += 1;
            (i, item)
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<P: std::fmt::Debug> std::fmt::Debug for Enumerate<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Enumerate")
            .field("inner", &self.inner)
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}
