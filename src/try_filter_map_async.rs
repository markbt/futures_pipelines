use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Pipeline adaptor that filters and transforms `Ok` items with a fallible async
/// function, passing every `Err` item through unchanged.
///
/// For an `Ok(v)` item the future resolves to `Result<Option<U>, E>`: `Ok(None)`
/// drops the item, `Ok(Some(u))` yields `Ok(u)`, and `Err(e)` yields `Err(e)`.
/// One future is active at a time (source order is preserved).
///
/// The inner pipeline is driven via [`Pipeline::poll`] even while the mapping
/// future or a downstream stage is busy.
///
/// Returned by
/// [`TryPipelineExt::try_filter_map_async`](crate::TryPipelineExt::try_filter_map_async).
#[pin_project]
pub struct TryFilterMapAsync<P, F, Fut>
where
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    // The next output ready for `next()`, stored as the raw future output type.
    // Only ever `Ok(Some(_))` (a kept mapping) or `Err(_)` (a mapping error or a
    // passed-through inner error) — never `Ok(None)`, which is dropped in poll.
    next: Option<Fut::Output>,
}

impl<P, F, Fut> TryFilterMapAsync<P, F, Fut>
where
    Fut: Future,
{
    pub(crate) fn new(inner: P, func: F) -> Self {
        TryFilterMapAsync {
            inner,
            func,
            curr: None,
            next: None,
        }
    }
}

impl<P, T, E, U, F, Fut> Pipeline for TryFilterMapAsync<P, F, Fut>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(T) -> Fut,
    Fut: Future<Output = Result<Option<U>, E>>,
{
    type Item = Result<U, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let out = ready!(curr.poll(cx));
                this.curr.set(None);
                match out {
                    // Dropped: loop to try the next item.
                    Ok(None) => {}
                    // Kept mapping (Ok(Some)) or mapping error (Err): buffer it.
                    other => {
                        *this.next = Some(other);
                        return Poll::Pending;
                    }
                }
            } else if this.next.is_none() {
                match this.inner.as_mut().next(cx) {
                    Some(Ok(v)) => {
                        let fut = (this.func)(v);
                        this.curr.set(Some(fut));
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
        let out = this.next.take()?;
        cx.waker().wake_by_ref();
        Some(match out {
            Ok(Some(u)) => Ok(u),
            Ok(None) => unreachable!("Ok(None) is dropped in poll(), never buffered"),
            Err(e) => Err(e),
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Any Ok may map to None, so the lower bound collapses to 0. The
        // buffered result plus an in-flight mapping each yield at most one.
        let extra = self.next.is_some() as usize + self.curr.is_some() as usize;
        (0, self.inner.size_hint().1.map(|h| h.saturating_add(extra)))
    }
}

impl<P, F, Fut> std::fmt::Debug for TryFilterMapAsync<P, F, Fut>
where
    P: std::fmt::Debug,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryFilterMapAsync")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
