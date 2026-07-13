use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Pipeline adaptor that applies an async function to each item sequentially.
///
/// One future is active at a time; the next item is not requested from the
/// inner pipeline until the current future resolves. Results are always
/// delivered in source order.
///
/// Returned by [`PipelineExt::then`](crate::PipelineExt::then).
#[pin_project]
pub struct Then<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    #[pin]
    pub(crate) inner: P,
    pub(crate) func: F,
    #[pin]
    pub(crate) curr: Option<Fut>,
    pub(crate) next: Option<Fut::Output>,
}

impl<P, F, Fut> Pipeline for Then<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    type Item = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let next = ready!(curr.poll(cx));
                this.curr.set(None);
                *this.next = Some(next);
                return Poll::Pending;
            } else if this.next.is_none() {
                if let Some(item) = this.inner.as_mut().next(cx) {
                    let fut = (this.func)(item);
                    this.curr.set(Some(fut));
                } else {
                    return inner_poll;
                }
            } else {
                return Poll::Pending;
            }
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let next = this.next.take();
        if next.is_some() {
            cx.waker().wake_by_ref();
        }
        next
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // One output per input, plus the in-flight future and buffered result.
        let extra = self.curr.is_some() as usize + self.next.is_some() as usize;
        let (lo, hi) = self.inner.size_hint();
        (
            lo.saturating_add(extra),
            hi.map(|h| h.saturating_add(extra)),
        )
    }
}

impl<P, F, Fut> std::fmt::Debug for Then<P, F, Fut>
where
    P: Pipeline + std::fmt::Debug,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Then")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
