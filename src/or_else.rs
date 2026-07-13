use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Pipeline adaptor that applies an async recovery function to the `Err` value
/// of each item sequentially, passing `Ok` items through unchanged.
///
/// One future is active at a time; the next item is not requested from the inner
/// pipeline until the current future resolves. Results are delivered in source
/// order, so a passed-through `Ok` keeps its position relative to the recovered
/// results.
///
/// Returned by [`TryPipelineExt::or_else`](crate::TryPipelineExt::or_else).
#[pin_project]
pub struct OrElse<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    next: Option<Fut::Output>,
}

impl<P, F, Fut> OrElse<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    pub(crate) fn new(inner: P, func: F) -> Self {
        OrElse {
            inner,
            func,
            curr: None,
            next: None,
        }
    }
}

impl<P, T, E, E2, F, Fut> Pipeline for OrElse<P, F, Fut>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(E) -> Fut,
    Fut: Future<Output = Result<T, E2>>,
{
    type Item = Result<T, E2>;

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
                    match item {
                        Err(e) => {
                            let fut = (this.func)(e);
                            this.curr.set(Some(fut));
                        }
                        // Error-transparent: pass the Ok straight through,
                        // preserving its source position.
                        Ok(v) => {
                            *this.next = Some(Ok(v));
                            return Poll::Pending;
                        }
                    }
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

impl<P, F, Fut> std::fmt::Debug for OrElse<P, F, Fut>
where
    P: Pipeline + std::fmt::Debug,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrElse")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}
