use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that filters and transforms `Ok` items with a fallible sync
/// function, passing every `Err` item through unchanged.
///
/// For an `Ok(v)` item the function returns `Result<Option<U>, E>`: `Ok(None)`
/// drops the item, `Ok(Some(u))` yields `Ok(u)`, and `Err(e)` yields `Err(e)`.
/// When an item is dropped, `next()` loops immediately to try the next item
/// rather than returning `None`.
///
/// Returned by
/// [`TryPipelineExt::try_filter_map`](crate::TryPipelineExt::try_filter_map).
#[pin_project]
#[derive(Clone)]
pub struct TryFilterMap<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> TryFilterMap<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        TryFilterMap { inner, func }
    }
}

impl<P, T, E, U, F> Pipeline for TryFilterMap<P, F>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(T) -> Result<Option<U>, E>,
{
    type Item = Result<U, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let mut this = self.project();
        loop {
            match this.inner.as_mut().next(cx) {
                Some(Ok(v)) => match (this.func)(v) {
                    Ok(Some(u)) => return Some(Ok(u)),
                    Ok(None) => continue,
                    Err(e) => return Some(Err(e)),
                },
                Some(Err(e)) => return Some(Err(e)),
                None => return None,
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Any Ok item may map to None, so the lower bound collapses to 0.
        (0, self.inner.size_hint().1)
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for TryFilterMap<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryFilterMap")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
