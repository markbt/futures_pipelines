use crate::subexecutor::settle;
use crate::Pipeline;
use futures_util::Stream as _;
use pin_project::pin_project;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that applies an async function to up to `buffer` items
/// concurrently, yielding results in **completion order**.
///
/// Unlike [`ThenBuffered`](crate::ThenBuffered), which preserves
/// source order, this adaptor lets faster futures overtake slower ones. Results
/// are collected via [`FuturesUnordered`](futures_util::stream::FuturesUnordered)
/// and queued until the downstream stage requests them.
///
/// The inner pipeline is driven via [`Pipeline::poll`] even while a downstream
/// sequential stage is active — this is the core property that eliminates the
/// subexecutor problem.
///
/// Returned by
/// [`PipelineExt::then_buffered_unordered`](crate::PipelineExt::then_buffered_unordered).
#[pin_project]
pub struct ThenBufferedUnordered<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    #[pin]
    pub(crate) inner: P,
    pub(crate) func: F,
    #[pin]
    pub(crate) curr: futures_util::stream::FuturesUnordered<Fut>,
    pub(crate) next: VecDeque<Fut::Output>,
    pub(crate) buffer: usize,
}

/// The pipeline type returned by
/// [`PipelineExt::buffered_unordered`](crate::PipelineExt::buffered_unordered):
/// a [`ThenBufferedUnordered`] whose mapping function is the identity, so a
/// pipeline whose items are [`Future`]s drives up to `buffer` of them
/// concurrently, yielding outputs in completion order.
pub type BufferedUnordered<P> = ThenBufferedUnordered<
    P,
    fn(<P as Pipeline>::Item) -> <P as Pipeline>::Item,
    <P as Pipeline>::Item,
>;

impl<P, F, Fut> Pipeline for ThenBufferedUnordered<P, F, Fut>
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
                this.curr.as_mut().push(fut);
            } else {
                break;
            }
        }
        while let Poll::Ready(Some(result)) = this.curr.as_mut().poll_next(cx) {
            this.next.push_back(result);
        }
        settle(!this.next.is_empty() || !this.curr.is_empty(), inner_poll)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let item = this.next.pop_front();
        if item.is_some() {
            cx.waker().wake_by_ref();
        }
        item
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

impl<P, F, Fut> std::fmt::Debug for ThenBufferedUnordered<P, F, Fut>
where
    P: Pipeline + std::fmt::Debug,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThenBufferedUnordered")
            .field("inner", &self.inner)
            .field("buffer", &self.buffer)
            .field("in_flight", &self.curr.len())
            .field("buffered", &self.next.len())
            .finish_non_exhaustive()
    }
}
