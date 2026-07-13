use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Pipeline adaptor that keeps only `Ok` items for which an async predicate
/// resolves to `true`, passing every `Err` item through unchanged.
///
/// One predicate future is active at a time (source order is preserved). The
/// predicate is called with `&Ok`; as with
/// [`futures::TryStreamExt::try_filter`](futures_util::TryStreamExt::try_filter),
/// the returned future may not borrow that reference (its type is independent of
/// the borrow), so read what you need synchronously and move it into the future.
///
/// The inner pipeline is driven via [`Pipeline::poll`] even while the predicate
/// future or a downstream stage is busy.
///
/// Returned by
/// [`TryPipelineExt::try_filter_async`](crate::TryPipelineExt::try_filter_async).
#[pin_project]
pub struct TryFilterAsync<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    // The `Ok(_)` item currently under test, held by value while `curr` runs.
    pending: Option<P::Item>,
    // The next output ready for `next()` (a kept `Ok` or a passed-through `Err`).
    next: Option<P::Item>,
}

impl<P, F, Fut> TryFilterAsync<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    pub(crate) fn new(inner: P, func: F) -> Self {
        TryFilterAsync {
            inner,
            func,
            curr: None,
            pending: None,
            next: None,
        }
    }
}

impl<P, T, E, F, Fut> Pipeline for TryFilterAsync<P, F, Fut>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(&T) -> Fut,
    Fut: Future<Output = bool>,
{
    type Item = Result<T, E>;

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
                    Some(Ok(v)) => {
                        let fut = (this.func)(&v);
                        this.curr.set(Some(fut));
                        *this.pending = Some(Ok(v));
                    }
                    // Error-transparent: pass the Err straight through.
                    Some(Err(e)) => {
                        *this.next = Some(Err(e));
                        return Poll::Pending;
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
        // Any Ok may be filtered out, so the lower bound collapses to 0. The
        // buffered/in-flight items each yield at most one, so they bump the
        // upper bound.
        let extra = self.next.is_some() as usize + self.pending.is_some() as usize;
        (0, self.inner.size_hint().1.map(|h| h.saturating_add(extra)))
    }
}

impl<P, F, Fut> std::fmt::Debug for TryFilterAsync<P, F, Fut>
where
    P: Pipeline + std::fmt::Debug,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryFilterAsync")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
