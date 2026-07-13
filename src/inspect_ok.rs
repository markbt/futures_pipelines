use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that calls a function on the `Ok` value of each item for
/// side effects, passing every item (`Ok` or `Err`) through unchanged.
///
/// Returned by [`TryPipelineExt::inspect_ok`](crate::TryPipelineExt::inspect_ok).
#[pin_project]
#[derive(Clone)]
pub struct InspectOk<P, F> {
    #[pin]
    inner: P,
    func: F,
}

impl<P, F> InspectOk<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        InspectOk { inner, func }
    }
}

impl<P, T, E, F> Pipeline for InspectOk<P, F>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(&T),
{
    type Item = Result<T, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        this.inner.next(cx).inspect(|item| {
            if let Ok(v) = item {
                (this.func)(v);
            }
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for InspectOk<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InspectOk")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
