use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that filters and transforms items with a sync function.
///
/// Items for which `f` returns `None` are skipped; `next()` loops immediately
/// to try the next item rather than returning `None`, avoiding an extra poll
/// cycle per skipped item.
///
/// Returned by [`PipelineExt::filter_map`](crate::PipelineExt::filter_map).
#[pin_project]
#[derive(Clone)]
pub struct FilterMap<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> FilterMap<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        FilterMap { inner, func }
    }
}

impl<P, B, F> Pipeline for FilterMap<P, F>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Option<B>,
{
    type Item = B;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<B> {
        let mut this = self.project();
        loop {
            match this.inner.as_mut().next(cx) {
                Some(item) => {
                    if let Some(b) = (this.func)(item) {
                        return Some(b);
                    }
                }
                None => return None,
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Any item may map to None, so the lower bound collapses to 0.
        (0, self.inner.size_hint().1)
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for FilterMap<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FilterMap")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
