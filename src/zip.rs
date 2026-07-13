use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that pairs items from two pipelines into tuples.
///
/// Both inner pipelines are driven on every `poll` call. Items are buffered
/// until both sides have an item ready, then yielded as a pair. Stops when
/// either side is exhausted.
///
/// Returned by [`PipelineExt::zip`](crate::PipelineExt::zip).
#[pin_project]
pub struct Zip<P1, P2>
where
    P1: Pipeline,
    P2: Pipeline,
{
    #[pin]
    first: P1,
    #[pin]
    second: P2,
    buf_first: Option<P1::Item>,
    buf_second: Option<P2::Item>,
}

impl<P1, P2> Zip<P1, P2>
where
    P1: Pipeline,
    P2: Pipeline,
{
    pub(crate) fn new(first: P1, second: P2) -> Self {
        Zip {
            first,
            second,
            buf_first: None,
            buf_second: None,
        }
    }
}

impl<P1, P2> Pipeline for Zip<P1, P2>
where
    P1: Pipeline,
    P2: Pipeline,
{
    type Item = (P1::Item, P2::Item);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        // Drive both inner pipelines unconditionally so neither stalls.
        let first_poll = this.first.as_mut().poll(cx);
        let second_poll = this.second.as_mut().poll(cx);

        // Refill each buffer slot if empty.
        if this.buf_first.is_none() {
            *this.buf_first = this.first.as_mut().next(cx);
        }
        if this.buf_second.is_none() {
            *this.buf_second = this.second.as_mut().next(cx);
        }

        // If both slots are full, we have a pair ready to deliver. Don't
        // wake_by_ref() here: waking belongs to next() (only when it
        // actually returns Some). A downstream sequential stage may leave
        // the pair sitting here for a while without draining it, and an
        // unconditional wake would busy-loop forever waiting for that
        // drain, starving paused-time clocks of any advancement.
        if this.buf_first.is_some() && this.buf_second.is_some() {
            return Poll::Pending;
        }

        // If either side is exhausted with nothing buffered, no more pairs
        // can be formed.
        let first_exhausted = first_poll.is_ready() && this.buf_first.is_none();
        let second_exhausted = second_poll.is_ready() && this.buf_second.is_none();

        if first_exhausted || second_exhausted {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<(P1::Item, P2::Item)> {
        let this = self.project();
        match (this.buf_first.take(), this.buf_second.take()) {
            (Some(a), Some(b)) => {
                cx.waker().wake_by_ref();
                Some((a, b))
            }
            (a, b) => {
                // One or both slots empty: put back what we took and signal no pair.
                *this.buf_first = a;
                *this.buf_second = b;
                None
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // A buffered item on a side counts as one more available item there.
        let add = |(lo, hi): (usize, Option<usize>), buffered: bool| {
            let extra = buffered as usize;
            (lo + extra, hi.map(|h| h + extra))
        };
        let (a_lo, a_hi) = add(self.first.size_hint(), self.buf_first.is_some());
        let (b_lo, b_hi) = add(self.second.size_hint(), self.buf_second.is_some());
        // Zip yields min(a, b) pairs.
        let lo = a_lo.min(b_lo);
        let hi = match (a_hi, b_hi) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        (lo, hi)
    }
}

impl<P1, P2> std::fmt::Debug for Zip<P1, P2>
where
    P1: Pipeline + std::fmt::Debug,
    P2: Pipeline + std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Zip")
            .field("first", &self.first)
            .field("second", &self.second)
            .field("buffered_first", &self.buf_first.is_some())
            .field("buffered_second", &self.buf_second.is_some())
            .finish_non_exhaustive()
    }
}

impl<P1, P2> Clone for Zip<P1, P2>
where
    P1: Pipeline + Clone,
    P2: Pipeline + Clone,
    P1::Item: Clone,
    P2::Item: Clone,
{
    fn clone(&self) -> Self {
        Zip {
            first: self.first.clone(),
            second: self.second.clone(),
            buf_first: self.buf_first.clone(),
            buf_second: self.buf_second.clone(),
        }
    }
}
