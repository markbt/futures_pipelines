use crate::subexecutor::settle;
use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Pipeline adaptor that skips items while an async predicate resolves to
/// `true`, then yields all remaining items.
///
/// The first item for which the predicate resolves to `false` is yielded, along
/// with every item after it (the predicate is not consulted again). One
/// predicate future is active at a time (source order is preserved). The
/// predicate is called with `&Item`; the returned future may not borrow that
/// reference, so read what you need synchronously and move it into the future.
///
/// Returned by [`PipelineExt::skip_while_async`](crate::PipelineExt::skip_while_async).
#[pin_project]
pub struct SkipWhileAsync<P, F, Fut>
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
    // The first non-skipped item, buffered at the moment skipping ends.
    next: Option<P::Item>,
    skipping: bool,
}

impl<P, F, Fut> SkipWhileAsync<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    pub(crate) fn new(inner: P, func: F) -> Self {
        SkipWhileAsync {
            inner,
            func,
            curr: None,
            pending: None,
            next: None,
            skipping: true,
        }
    }
}

impl<P, F, Fut> Pipeline for SkipWhileAsync<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(&P::Item) -> Fut,
    Fut: Future<Output = bool>,
{
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        if !*this.skipping {
            // Pass-through phase: `next()` delegates straight to the inner
            // pipeline; only the buffered transition item keeps us Pending.
            return settle(this.next.is_some(), inner_poll);
        }

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let skip = ready!(curr.poll(cx));
                this.curr.set(None);
                let item = this.pending.take().expect("pending item while curr active");
                if skip {
                    // Still skipping: drop and loop to test the next item.
                } else {
                    // First non-skipped item: stop skipping and yield it.
                    *this.skipping = false;
                    *this.next = Some(item);
                    return Poll::Pending;
                }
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
        let mut this = self.project();
        // The buffered transition item takes priority.
        if let Some(item) = this.next.take() {
            cx.waker().wake_by_ref();
            return Some(item);
        }
        if !*this.skipping {
            // Pass-through: delegate directly (the inner pipeline wakes itself).
            return this.inner.as_mut().next(cx);
        }
        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lo, hi) = self.inner.size_hint();
        let buffered = self.next.is_some() as usize;
        if self.skipping {
            // An unknown prefix may still be skipped.
            (
                0,
                hi.map(|h| h.saturating_add(self.pending.is_some() as usize)),
            )
        } else {
            // Done skipping: the buffered transition item plus everything left.
            (
                lo.saturating_add(buffered),
                hi.map(|h| h.saturating_add(buffered)),
            )
        }
    }
}

impl<P, F, Fut> std::fmt::Debug for SkipWhileAsync<P, F, Fut>
where
    P: Pipeline + std::fmt::Debug,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SkipWhileAsync")
            .field("inner", &self.inner)
            .field("skipping", &self.skipping)
            .finish_non_exhaustive()
    }
}
