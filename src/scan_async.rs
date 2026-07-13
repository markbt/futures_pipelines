use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Pipeline adaptor that threads mutable state through each item, yielding the
/// mapped result of an async function.
///
/// If the future resolves to `None`, the pipeline terminates immediately. One
/// future is active at a time (source order is preserved). The state is passed
/// as `&mut St` to the closure synchronously; the returned future may not borrow
/// it (update state synchronously, compute the output asynchronously).
///
/// Returned by [`PipelineExt::scan_async`](crate::PipelineExt::scan_async).
#[pin_project]
pub struct ScanAsync<P, St, F, Fut>
where
    Fut: Future,
{
    #[pin]
    inner: P,
    state: St,
    func: F,
    #[pin]
    curr: Option<Fut>,
    // The next output, stored as the raw future output. Only ever `Some(Some(_))`;
    // a `None` output terminates the pipeline rather than being buffered.
    next: Option<Fut::Output>,
    done: bool,
}

impl<P, St, F, Fut> ScanAsync<P, St, F, Fut>
where
    Fut: Future,
{
    pub(crate) fn new(inner: P, state: St, func: F) -> Self {
        ScanAsync {
            inner,
            state,
            func,
            curr: None,
            next: None,
            done: false,
        }
    }
}

impl<P, St, B, F, Fut> Pipeline for ScanAsync<P, St, F, Fut>
where
    P: Pipeline,
    F: FnMut(&mut St, P::Item) -> Fut,
    Fut: Future<Output = Option<B>>,
{
    type Item = B;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if *this.done {
            return Poll::Ready(());
        }
        let inner_poll = this.inner.as_mut().poll(cx);

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let out = ready!(curr.poll(cx));
                this.curr.set(None);
                if out.is_some() {
                    *this.next = Some(out);
                    return Poll::Pending;
                }
                // Mapped to None: terminate.
                *this.done = true;
                return Poll::Ready(());
            } else if this.next.is_none() {
                match this.inner.as_mut().next(cx) {
                    Some(item) => {
                        let fut = (this.func)(&mut *this.state, item);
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
        if self.done {
            return (0, Some(0));
        }
        // May stop at any item, so the lower bound collapses to 0.
        let extra = self.next.is_some() as usize + self.curr.is_some() as usize;
        (0, self.inner.size_hint().1.map(|h| h.saturating_add(extra)))
    }
}

impl<P, St, F, Fut> std::fmt::Debug for ScanAsync<P, St, F, Fut>
where
    P: std::fmt::Debug,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanAsync")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
