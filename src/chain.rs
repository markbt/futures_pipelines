use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that yields all items from the first pipeline, then all
/// items from the second.
///
/// Both pipelines are driven on every `poll` call, even while the first is
/// still active. This keeps the second pipeline's internal futures alive
/// (e.g. network keepalives, in-flight async work). The tradeoff is that
/// buffered combinators in the second pipeline may begin prefetching items
/// before the first is exhausted.
///
/// Returned by [`PipelineExt::chain`](crate::PipelineExt::chain).
#[pin_project]
#[derive(Clone)]
pub struct Chain<P1, P2> {
    #[pin]
    first: P1,
    #[pin]
    second: P2,
    first_done: bool,
}

impl<P1, P2> Chain<P1, P2> {
    pub(crate) fn new(first: P1, second: P2) -> Self {
        Chain {
            first,
            second,
            first_done: false,
        }
    }
}

impl<P1, P2> Pipeline for Chain<P1, P2>
where
    P1: Pipeline,
    P2: Pipeline<Item = P1::Item>,
{
    type Item = P1::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if !*this.first_done {
            // Always drive second to keep its internal futures alive.
            let _ = this.second.as_mut().poll(cx);
            match this.first.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    *this.first_done = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                Poll::Pending => Poll::Pending,
            }
        } else {
            this.second.as_mut().poll(cx)
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P1::Item> {
        let this = self.project();
        if !*this.first_done {
            this.first.next(cx)
        } else {
            this.second.next(cx)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (a_lo, a_hi) = if self.first_done {
            (0, Some(0))
        } else {
            self.first.size_hint()
        };
        let (b_lo, b_hi) = self.second.size_hint();
        let lo = a_lo.saturating_add(b_lo);
        let hi = match (a_hi, b_hi) {
            (Some(a), Some(b)) => a.checked_add(b),
            _ => None,
        };
        (lo, hi)
    }
}

impl<P1: std::fmt::Debug, P2: std::fmt::Debug> std::fmt::Debug for Chain<P1, P2> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Chain")
            .field("first", &self.first)
            .field("second", &self.second)
            .field("first_done", &self.first_done)
            .finish()
    }
}
