use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that applies a sync function to the `Ok` value of each item,
/// passing `Err` items through unchanged.
///
/// Returned by [`TryPipelineExt::map_ok`](crate::TryPipelineExt::map_ok).
#[pin_project]
#[derive(Clone)]
pub struct MapOk<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> MapOk<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        MapOk { inner, func }
    }
}

impl<P, T, E, U, F> Pipeline for MapOk<P, F>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(T) -> U,
{
    type Item = Result<U, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        this.inner.next(cx).map(|item| item.map(|t| (this.func)(t)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for MapOk<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MapOk")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
