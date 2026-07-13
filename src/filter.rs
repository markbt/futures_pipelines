use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that yields only items matching a sync predicate.
///
/// When the predicate rejects an item, `next()` loops immediately to try the
/// next item rather than returning `None`, avoiding an extra poll cycle per
/// rejected item.
///
/// Returned by [`PipelineExt::filter`](crate::PipelineExt::filter).
#[pin_project]
#[derive(Clone)]
pub struct Filter<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> Filter<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        Filter { inner, func }
    }
}

impl<P, F> Pipeline for Filter<P, F>
where
    P: Pipeline,
    F: FnMut(&P::Item) -> bool,
{
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P::Item> {
        let mut this = self.project();
        loop {
            match this.inner.as_mut().next(cx) {
                Some(item) if (this.func)(&item) => return Some(item),
                Some(_) => continue,
                None => return None,
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Any item may be filtered out, so the lower bound collapses to 0.
        (0, self.inner.size_hint().1)
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for Filter<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Filter")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
