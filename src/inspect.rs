use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that calls a function on each item for side effects,
/// passing it through unchanged.
///
/// Returned by [`PipelineExt::inspect`](crate::PipelineExt::inspect).
#[pin_project]
#[derive(Clone)]
pub struct Inspect<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> Inspect<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        Inspect { inner, func }
    }
}

impl<P, F> Pipeline for Inspect<P, F>
where
    P: Pipeline,
    F: FnMut(&P::Item),
{
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P::Item> {
        let this = self.project();
        this.inner.next(cx).inspect(|item| (this.func)(item))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for Inspect<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inspect")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
