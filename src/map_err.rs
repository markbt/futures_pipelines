use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that applies a sync function to the `Err` value of each item,
/// passing `Ok` items through unchanged.
///
/// Returned by [`TryPipelineExt::map_err`](crate::TryPipelineExt::map_err).
#[pin_project]
#[derive(Clone)]
pub struct MapErr<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> MapErr<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        MapErr { inner, func }
    }
}

impl<P, T, E, E2, F> Pipeline for MapErr<P, F>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(E) -> E2,
{
    type Item = Result<T, E2>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        this.inner
            .next(cx)
            .map(|item| item.map_err(|e| (this.func)(e)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for MapErr<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MapErr")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
