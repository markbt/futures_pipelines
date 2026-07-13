use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Pipeline adaptor that yields only items for which an async predicate resolves
/// to `true`.
///
/// One predicate future is active at a time (source order is preserved). The
/// predicate is called with `&Item`; as with
/// [`futures::StreamExt::filter`](futures_util::StreamExt::filter), the returned
/// future may not borrow that reference (its type is independent of the borrow),
/// so read what you need synchronously and move it into the future.
///
/// The inner pipeline is driven via [`Pipeline::poll`] even while the predicate
/// future or a downstream stage is busy.
///
/// Returned by [`PipelineExt::filter_async`](crate::PipelineExt::filter_async).
#[pin_project]
pub struct FilterAsync<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    // The item currently under test, held by value while `curr` runs.
    pending: Option<P::Item>,
    // The next output ready for `next()`.
    next: Option<P::Item>,
}

impl<P, F, Fut> FilterAsync<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    pub(crate) fn new(inner: P, func: F) -> Self {
        FilterAsync {
            inner,
            func,
            curr: None,
            pending: None,
            next: None,
        }
    }
}

impl<P, F, Fut> Pipeline for FilterAsync<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(&P::Item) -> Fut,
    Fut: Future<Output = bool>,
{
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let keep = ready!(curr.poll(cx));
                this.curr.set(None);
                let item = this.pending.take().expect("pending item while curr active");
                if keep {
                    *this.next = Some(item);
                    return Poll::Pending;
                }
                // Rejected: drop it and loop to try the next item.
            } else if this.next.is_none() {
                match this.inner.as_mut().next(cx) {
                    Some(item) => {
                        let fut = (this.func)(&item);
                        this.curr.set(Some(fut));
                        *this.pending = Some(item);
                    }
                    None => return inner_poll,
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
        // Any item may be filtered out, so the lower bound collapses to 0.
        let extra = self.next.is_some() as usize + self.pending.is_some() as usize;
        (0, self.inner.size_hint().1.map(|h| h.saturating_add(extra)))
    }
}

impl<P, F, Fut> std::fmt::Debug for FilterAsync<P, F, Fut>
where
    P: Pipeline + std::fmt::Debug,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FilterAsync")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
