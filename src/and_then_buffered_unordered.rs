use crate::subexecutor::settle;
use crate::Pipeline;
use futures_util::future::Either;
use futures_util::stream::FuturesUnordered;
use futures_util::Stream as _;
use pin_project::pin_project;
use std::collections::VecDeque;
use std::future::{ready, Future, Ready};
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that applies an async function to the `Ok` value of up to
/// `buffer` items concurrently, yielding results in **completion order** and
/// passing `Err` items through unchanged.
///
/// This is the fallible, error-transparent counterpart of
/// [`ThenBufferedUnordered`](crate::ThenBufferedUnordered).
/// Order is not preserved, so a passed-through `Err` (routed through the same
/// [`FuturesUnordered`] as an immediately-ready future) may be delivered before
/// slower `Ok` results. Errors are never short-circuited here — that is the job
/// of the downstream terminal.
///
/// The inner pipeline is driven via [`Pipeline::poll`] even while a downstream
/// sequential stage is active — the core property that eliminates the
/// subexecutor problem.
///
/// Returned by
/// [`TryPipelineExt::and_then_buffered_unordered`](crate::TryPipelineExt::and_then_buffered_unordered).
#[pin_project]
pub struct AndThenBufferedUnordered<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: FuturesUnordered<Either<Fut, Ready<Fut::Output>>>,
    next: VecDeque<Fut::Output>,
    buffer: usize,
}

/// The pipeline type returned by
/// [`TryPipelineExt::try_buffered_unordered`](crate::TryPipelineExt::try_buffered_unordered):
/// an [`AndThenBufferedUnordered`] whose mapping function is the identity, so a
/// `TryPipeline` whose `Ok` values are already fallible futures drives up to
/// `buffer` of them concurrently, in completion order (`Err` items pass through).
pub type TryBufferedUnordered<P> = AndThenBufferedUnordered<
    P,
    fn(<P as crate::TryPipeline>::Ok) -> <P as crate::TryPipeline>::Ok,
    <P as crate::TryPipeline>::Ok,
>;

impl<P, F, Fut> AndThenBufferedUnordered<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    pub(crate) fn new(inner: P, func: F, buffer: usize) -> Self {
        AndThenBufferedUnordered {
            inner,
            func,
            curr: FuturesUnordered::new(),
            next: VecDeque::new(),
            buffer,
        }
    }
}

impl<P, T, E, U, F, Fut> Pipeline for AndThenBufferedUnordered<P, F, Fut>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(T) -> Fut,
    Fut: Future<Output = Result<U, E>>,
{
    type Item = Result<U, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        while this.next.len() + this.curr.len() < *this.buffer {
            if let Some(item) = this.inner.as_mut().next(cx) {
                match item {
                    Ok(v) => this.curr.as_mut().push(Either::Left((this.func)(v))),
                    Err(e) => this.curr.as_mut().push(Either::Right(ready(Err(e)))),
                }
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

impl<P, F, Fut> std::fmt::Debug for AndThenBufferedUnordered<P, F, Fut>
where
    P: Pipeline + std::fmt::Debug,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AndThenBufferedUnordered")
            .field("inner", &self.inner)
            .field("buffer", &self.buffer)
            .field("in_flight", &self.curr.len())
            .field("buffered", &self.next.len())
            .finish_non_exhaustive()
    }
}
