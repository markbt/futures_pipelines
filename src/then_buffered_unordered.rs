use crate::Pipeline;
use futures::Stream as _;
use pin_project::pin_project;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that applies an async function to up to `buffer` items
/// concurrently, yielding results in **completion order**.
///
/// Unlike [`ThenBuffered`](crate::then_buffered::ThenBuffered), which preserves
/// source order, this adaptor lets faster futures overtake slower ones. Results
/// are collected via [`FuturesUnordered`](futures::stream::FuturesUnordered)
/// and queued until the downstream stage requests them.
///
/// The inner pipeline is driven via [`Pipeline::poll`] even while a downstream
/// sequential stage is active — this is the core property that eliminates the
/// subexecutor problem.
///
/// Returned by
/// [`PipelineExt::then_buffered_unordered`](crate::ext::PipelineExt::then_buffered_unordered).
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
    pub(crate) curr: futures::stream::FuturesUnordered<Fut>,
    pub(crate) next: VecDeque<Fut::Output>,
    pub(crate) buffer: usize,
}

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
        if !this.next.is_empty() || !this.curr.is_empty() {
            Poll::Pending
        } else {
            inner_poll
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let item = this.next.pop_front();
        if item.is_some() {
            cx.waker().wake_by_ref();
        }
        item
    }
}
