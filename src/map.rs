use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that transforms each item with a sync function.
///
/// Returned by [`PipelineExt::map`](crate::PipelineExt::map).
#[pin_project]
#[derive(Clone)]
pub struct Map<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> Map<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        Map { inner, func }
    }
}

impl<P, B, F> Pipeline for Map<P, F>
where
    P: Pipeline,
    F: FnMut(P::Item) -> B,
{
    type Item = B;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<B> {
        let this = self.project();
        this.inner.next(cx).map(|item| (this.func)(item))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for Map<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Map")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
