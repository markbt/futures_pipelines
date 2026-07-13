use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Pipeline adaptor that filters and transforms items with an async function.
///
/// For each item the future resolves to `Option<B>`: `Some(b)` yields `b`,
/// `None` drops the item. One future is active at a time (source order is
/// preserved).
///
/// The inner pipeline is driven via [`Pipeline::poll`] even while the mapping
/// future or a downstream stage is busy.
///
/// Returned by [`PipelineExt::filter_map_async`](crate::PipelineExt::filter_map_async).
#[pin_project]
pub struct FilterMapAsync<P, F, Fut>
where
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    // The next output, stored as the raw future output. Only ever `Some(Some(_))`
    // (a kept mapping); `None` mappings are dropped in poll and never buffered.
    next: Option<Fut::Output>,
}

impl<P, F, Fut> FilterMapAsync<P, F, Fut>
where
    Fut: Future,
{
    pub(crate) fn new(inner: P, func: F) -> Self {
        FilterMapAsync {
            inner,
            func,
            curr: None,
            next: None,
        }
    }
}

impl<P, B, F, Fut> Pipeline for FilterMapAsync<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future<Output = Option<B>>,
{
    type Item = B;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let out = ready!(curr.poll(cx));
                this.curr.set(None);
                if out.is_some() {
                    *this.next = Some(out);
                    return Poll::Pending;
                }
                // Mapped to None: drop and loop to try the next item.
            } else if this.next.is_none() {
                match this.inner.as_mut().next(cx) {
                    Some(item) => {
                        let fut = (this.func)(item);
                        this.curr.set(Some(fut));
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
        let out = this.next.take();
        if out.is_some() {
            cx.waker().wake_by_ref();
        }
        // `out` is `Some(Some(b))` or `None`; flatten to `Some(b)` / `None`.
        out.flatten()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Any item may map to None, so the lower bound collapses to 0.
        let extra = self.next.is_some() as usize + self.curr.is_some() as usize;
        (0, self.inner.size_hint().1.map(|h| h.saturating_add(extra)))
    }
}

impl<P, F, Fut> std::fmt::Debug for FilterMapAsync<P, F, Fut>
where
    P: std::fmt::Debug,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FilterMapAsync")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
