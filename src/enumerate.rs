use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that yields `(index, item)` pairs, starting from 0.
///
/// Returned by [`PipelineExt::enumerate`](crate::ext::PipelineExt::enumerate).
#[pin_project]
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
