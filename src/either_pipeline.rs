use crate::Pipeline;
use either::Either;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Lets two differently-typed pipeline chains share a common type, so an
/// `if`/`else` (or similar runtime branch) that builds a different chain per
/// arm can still produce a single value — without the heap allocation
/// `boxed()`/`boxed_local()` require.
///
/// Returned by [`PipelineExt::left_pipeline`](crate::ext::PipelineExt::left_pipeline)
/// and [`PipelineExt::right_pipeline`](crate::ext::PipelineExt::right_pipeline).
impl<L, R> Pipeline for Either<L, R>
where
    L: Pipeline,
    R: Pipeline<Item = L::Item>,
{
    type Item = L::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match self.as_pin_mut() {
            Either::Left(l) => l.poll(cx),
            Either::Right(r) => r.poll(cx),
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        match self.as_pin_mut() {
            Either::Left(l) => l.next(cx),
            Either::Right(r) => r.next(cx),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Either::Left(l) => l.size_hint(),
            Either::Right(r) => r.size_hint(),
        }
    }
}
