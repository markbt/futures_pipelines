use crate::Pipeline;
use pin_project::pin_project;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that converts the `Err` value of each item into another
/// error type via [`Into`], passing `Ok` items through unchanged.
///
/// Returned by [`TryPipelineExt::err_into`](crate::TryPipelineExt::err_into).
#[pin_project]
#[derive(Clone)]
pub struct ErrInto<P, E2> {
    #[pin]
    inner: P,
    // `fn() -> E2` keeps `ErrInto` covariant in `E2` and unconditionally
    // `Send`/`Sync`; the target error type is only ever produced, never stored.
    _marker: PhantomData<fn() -> E2>,
}

impl<P, E2> ErrInto<P, E2> {
    pub(crate) fn new(inner: P) -> Self {
        ErrInto {
            inner,
            _marker: PhantomData,
        }
    }
}

impl<P, T, E, E2> Pipeline for ErrInto<P, E2>
where
    P: Pipeline<Item = Result<T, E>>,
    E: Into<E2>,
{
    type Item = Result<T, E2>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        this.inner.next(cx).map(|item| item.map_err(Into::into))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<P: std::fmt::Debug, E2> std::fmt::Debug for ErrInto<P, E2> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ErrInto")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
