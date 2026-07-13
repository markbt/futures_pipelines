use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that threads mutable state through each item, yielding
/// the mapped result.
///
/// If the function returns `None`, the pipeline terminates immediately.
///
/// Returned by [`PipelineExt::scan`](crate::PipelineExt::scan).
#[pin_project]
#[derive(Clone)]
pub struct Scan<P, St, F> {
    #[pin]
    inner: P,
    state: St,
    func: F,
    done: bool,
}

impl<P, St, F> Scan<P, St, F> {
    pub(crate) fn new(inner: P, state: St, func: F) -> Self {
        Scan {
            inner,
            state,
            func,
            done: false,
        }
    }
}

impl<P: Pipeline, St, B, F: FnMut(&mut St, P::Item) -> Option<B>> Pipeline for Scan<P, St, F> {
    type Item = B;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        if *this.done {
            return Poll::Ready(());
        }
        this.inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<B> {
        let this = self.project();
        if *this.done {
            return None;
        }
        let item = this.inner.next(cx)?;
        match (this.func)(this.state, item) {
            Some(b) => Some(b),
            None => {
                *this.done = true;
                cx.waker().wake_by_ref();
                None
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            (0, Some(0))
        } else {
            // May stop at any item, so the lower bound collapses to 0.
            (0, self.inner.size_hint().1)
        }
    }
}

impl<P: std::fmt::Debug, St, F> std::fmt::Debug for Scan<P, St, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scan")
            .field("inner", &self.inner)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}
