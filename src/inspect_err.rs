use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that calls a function on the `Err` value of each item for
/// side effects, passing every item (`Ok` or `Err`) through unchanged.
///
/// Returned by [`TryPipelineExt::inspect_err`](crate::TryPipelineExt::inspect_err).
#[pin_project]
#[derive(Clone)]
pub struct InspectErr<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> InspectErr<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        InspectErr { inner, func }
    }
}

impl<P, T, E, F> Pipeline for InspectErr<P, F>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(&E),
{
    type Item = Result<T, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        this.inner.next(cx).inspect(|item| {
            if let Err(e) = item {
                (this.func)(e);
            }
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for InspectErr<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InspectErr")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
