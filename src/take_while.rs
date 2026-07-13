use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that yields items while the predicate returns `true`,
/// then terminates.
///
/// The item that fails the predicate is consumed and dropped.
///
/// Returned by [`PipelineExt::take_while`](crate::PipelineExt::take_while).
#[pin_project]
#[derive(Clone)]
pub struct TakeWhile<P, F> {
    #[pin]
    inner: P,
    func: F,
    done: bool,
}

impl<P, F> TakeWhile<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        TakeWhile {
            inner,
            func,
            done: false,
        }
    }
}

impl<P: Pipeline, F: FnMut(&P::Item) -> bool> Pipeline for TakeWhile<P, F> {
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        if *this.done {
            return Poll::Ready(());
        }
        this.inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P::Item> {
        let this = self.project();
        if *this.done {
            return None;
        }
        let item = this.inner.next(cx)?;
        if (this.func)(&item) {
            Some(item)
        } else {
            *this.done = true;
            cx.waker().wake_by_ref();
            None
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

impl<P: std::fmt::Debug, F> std::fmt::Debug for TakeWhile<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TakeWhile")
            .field("inner", &self.inner)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}
