use crate::subexecutor::settle;
use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Pipeline adaptor that skips `Ok` items while a fallible async predicate
/// resolves to `Ok(true)`, then yields all remaining items. `Err` items pass
/// through unchanged.
///
/// The first `Ok` item for which the predicate resolves to `Ok(false)` is
/// yielded (and skipping stops), along with every item after it. A predicate
/// error (`Err`) is yielded and also stops skipping. Stream `Err` items are
/// error-transparent in both phases. One predicate future is active at a time
/// (source order is preserved); the predicate is called with `&Ok` and its
/// future may not borrow that reference.
///
/// Returned by
/// [`TryPipelineExt::try_skip_while_async`](crate::TryPipelineExt::try_skip_while_async).
#[pin_project]
pub struct TrySkipWhileAsync<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    // The `Ok(_)` item under test, held by value while `curr` runs.
    pending: Option<P::Item>,
    // The first non-skipped item (or a predicate error), buffered at transition.
    next: Option<P::Item>,
    skipping: bool,
}

impl<P, F, Fut> TrySkipWhileAsync<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    pub(crate) fn new(inner: P, func: F) -> Self {
        TrySkipWhileAsync {
            inner,
            func,
            curr: None,
            pending: None,
            next: None,
            skipping: true,
        }
    }
}

impl<P, T, E, F, Fut> Pipeline for TrySkipWhileAsync<P, F, Fut>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(&T) -> Fut,
    Fut: Future<Output = Result<bool, E>>,
{
    type Item = Result<T, E>;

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
                let verdict = ready!(curr.poll(cx));
                this.curr.set(None);
                match verdict {
                    // Still skipping: drop and loop to test the next item.
                    Ok(true) => *this.pending = None,
                    Ok(false) => {
                        let item = this.pending.take().expect("pending item while curr active");
                        *this.skipping = false;
                        *this.next = Some(item);
                        return Poll::Pending;
                    }
                    // Predicate error: surface it and stop skipping.
                    Err(e) => {
                        *this.pending = None;
                        *this.skipping = false;
                        *this.next = Some(Err(e));
                        return Poll::Pending;
                    }
                }
            } else if this.next.is_none() {
                match this.inner.as_mut().next(cx) {
                    Some(Ok(v)) => {
                        let fut = (this.func)(&v);
                        this.curr.set(Some(fut));
                        *this.pending = Some(Ok(v));
                    }
                    // Error-transparent: pass through, stay in the skip phase.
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
        let mut this = self.project();
        if let Some(item) = this.next.take() {
            cx.waker().wake_by_ref();
            return Some(item);
        }
        if !*this.skipping {
            return this.inner.as_mut().next(cx);
        }
        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lo, hi) = self.inner.size_hint();
        let buffered = self.next.is_some() as usize;
        if self.skipping {
            (
                0,
                hi.map(|h| h.saturating_add(self.pending.is_some() as usize)),
            )
        } else {
            (
                lo.saturating_add(buffered),
                hi.map(|h| h.saturating_add(buffered)),
            )
        }
    }
}

impl<P, F, Fut> std::fmt::Debug for TrySkipWhileAsync<P, F, Fut>
where
    P: Pipeline + std::fmt::Debug,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrySkipWhileAsync")
            .field("inner", &self.inner)
            .field("skipping", &self.skipping)
            .finish_non_exhaustive()
    }
}
