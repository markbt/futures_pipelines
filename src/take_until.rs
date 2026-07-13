use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that yields items until a future resolves, then
/// terminates.
///
/// Once the signal future is ready, remaining items in the inner pipeline
/// are abandoned.
///
/// Returned by [`PipelineExt::take_until`](crate::PipelineExt::take_until).
#[pin_project]
pub struct TakeUntil<P, Fut> {
    #[pin]
    inner: P,
    #[pin]
    signal: Fut,
    done: bool,
}

impl<P, Fut> TakeUntil<P, Fut> {
    pub(crate) fn new(inner: P, signal: Fut) -> Self {
        TakeUntil {
            inner,
            signal,
            done: false,
        }
    }
}

impl<P: Pipeline, Fut: Future> Pipeline for TakeUntil<P, Fut> {
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if *this.done {
            return Poll::Ready(());
        }
        if this.signal.poll(cx).is_ready() {
            *this.done = true;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        this.inner.as_mut().poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P::Item> {
        let this = self.project();
        if *this.done {
            return None;
        }
        this.inner.next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            (0, Some(0))
        } else {
            // The signal may fire at any time, so the lower bound is 0.
            (0, self.inner.size_hint().1)
        }
    }
}

impl<P: std::fmt::Debug, Fut> std::fmt::Debug for TakeUntil<P, Fut> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TakeUntil")
            .field("inner", &self.inner)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}
