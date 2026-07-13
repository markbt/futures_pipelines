use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that keeps only `Ok` items matching a sync predicate,
/// passing every `Err` item through unchanged.
///
/// When the predicate rejects an `Ok` item, `next()` loops immediately to try
/// the next item rather than returning `None`, avoiding an extra poll cycle per
/// rejected item.
///
/// Returned by [`TryPipelineExt::try_filter`](crate::TryPipelineExt::try_filter).
#[pin_project]
#[derive(Clone)]
pub struct TryFilter<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> TryFilter<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        TryFilter { inner, func }
    }
}

impl<P, T, E, F> Pipeline for TryFilter<P, F>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(&T) -> bool,
{
    type Item = Result<T, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let mut this = self.project();
        loop {
            match this.inner.as_mut().next(cx) {
                Some(Ok(v)) if (this.func)(&v) => return Some(Ok(v)),
                Some(Ok(_)) => continue,
                Some(Err(e)) => return Some(Err(e)),
                None => return None,
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Any Ok item may be filtered out, so the lower bound collapses to 0.
        // (Err items always pass, but the hint can't tell how many there are.)
        (0, self.inner.size_hint().1)
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for TryFilter<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryFilter")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
