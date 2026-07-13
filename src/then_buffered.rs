use crate::subexecutor::settle;
use crate::Pipeline;
use futures_util::Stream;
use pin_project::pin_project;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that applies an async function to up to `buffer` items
/// concurrently, preserving source order.
///
/// Unlike [`Then`](crate::Then), several futures may be in-flight
/// simultaneously. Results are collected in source order (via
/// [`FuturesOrdered`](futures_util::stream::FuturesOrdered)) and queued until the
/// downstream stage requests them.
///
/// The inner pipeline is driven via [`Pipeline::poll`] even while a downstream
/// sequential stage is active — this is the core property that eliminates the
/// subexecutor problem.
///
/// Returned by [`PipelineExt::then_buffered`](crate::PipelineExt::then_buffered).
#[pin_project]
pub struct ThenBuffered<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    #[pin]
    pub(crate) inner: P,
    pub(crate) func: F,
    #[pin]
    pub(crate) curr: futures_util::stream::FuturesOrdered<Fut>,
    pub(crate) next: VecDeque<Fut::Output>,
    pub(crate) buffer: usize,
}

/// The pipeline type returned by
/// [`PipelineExt::buffered`](crate::PipelineExt::buffered): a
/// [`ThenBuffered`] whose mapping function is the identity, so a pipeline whose
/// items are [`Future`]s drives up to `buffer` of them concurrently, in source
/// order.
pub type Buffered<P> =
    ThenBuffered<P, fn(<P as Pipeline>::Item) -> <P as Pipeline>::Item, <P as Pipeline>::Item>;

impl<P, F, Fut> Pipeline for ThenBuffered<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    type Item = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        while this.next.len() + this.curr.len() < *this.buffer {
            if let Some(item) = this.inner.as_mut().next(cx) {
                let fut = (this.func)(item);
                this.curr.as_mut().push_back(fut);
            } else {
                break;
            }
        }
        while let Poll::Ready(Some(next)) = this.curr.as_mut().poll_next(cx) {
            this.next.push_back(next);
        }
        settle(!this.next.is_empty() || !this.curr.is_empty(), inner_poll)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let next = this.next.pop_front();
        if next.is_some() {
            cx.waker().wake_by_ref();
        }
        next
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // One output per input, plus futures in flight and results buffered.
        let extra = self.curr.len() + self.next.len();
        let (lo, hi) = self.inner.size_hint();
        (
            lo.saturating_add(extra),
            hi.map(|h| h.saturating_add(extra)),
        )
    }
}

impl<P, F, Fut> std::fmt::Debug for ThenBuffered<P, F, Fut>
where
    P: Pipeline + std::fmt::Debug,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThenBuffered")
            .field("inner", &self.inner)
            .field("buffer", &self.buffer)
            .field("in_flight", &self.curr.len())
            .field("buffered", &self.next.len())
            .finish_non_exhaustive()
    }
}
