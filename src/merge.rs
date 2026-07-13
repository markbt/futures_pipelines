use crate::flat_map_buffered::Flatten;
use crate::iter::{iter, Iter};
use crate::Pipeline;
use crate::PipelineExt;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that interleaves two pipelines, yielding items from whichever
/// side has one ready.
///
/// Both inner pipelines are driven on every `poll` call, so a buffered producer
/// on one side keeps making progress regardless of the other side or a slow
/// downstream. Items are delivered in no particular order (whichever side is
/// ready); the pipeline is exhausted only when *both* sides are.
///
/// Returned by [`PipelineExt::merge`].
#[pin_project]
#[derive(Clone)]
pub struct Merge<P1, P2> {
    #[pin]
    first: P1,
    #[pin]
    second: P2,
    // Alternate which side `next()` tries first, so a fast (or infinite) side
    // cannot starve the other within a single drain loop.
    flip: bool,
}

impl<P1, P2> Merge<P1, P2> {
    pub(crate) fn new(first: P1, second: P2) -> Self {
        Merge {
            first,
            second,
            flip: false,
        }
    }
}

impl<P1, P2> Pipeline for Merge<P1, P2>
where
    P1: Pipeline,
    P2: Pipeline<Item = P1::Item>,
{
    type Item = P1::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        // Drive both inner pipelines unconditionally so neither stalls.
        let first_poll = this.first.as_mut().poll(cx);
        let second_poll = this.second.as_mut().poll(cx);
        // Exhausted only once both sides are done.
        if first_poll.is_ready() && second_poll.is_ready() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let mut this = self.project();
        let first_first = *this.flip;
        *this.flip = !*this.flip;
        // Delegate straight to the inners: the one that returns `Some` already
        // called `wake_by_ref`, so we do not wake here (like `Map`).
        if first_first {
            if let Some(item) = this.first.as_mut().next(cx) {
                return Some(item);
            }
            this.second.as_mut().next(cx)
        } else {
            if let Some(item) = this.second.as_mut().next(cx) {
                return Some(item);
            }
            this.first.as_mut().next(cx)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Every item from both sides is yielded, so the bounds add (unlike
        // `zip`, which takes the min).
        let (a_lo, a_hi) = self.first.size_hint();
        let (b_lo, b_hi) = self.second.size_hint();
        let lo = a_lo.saturating_add(b_lo);
        let hi = match (a_hi, b_hi) {
            (Some(a), Some(b)) => Some(a.saturating_add(b)),
            _ => None,
        };
        (lo, hi)
    }
}

/// Interleave many pipelines of the same type, yielding items from whichever is
/// ready. The result is exhausted only once every input pipeline is.
///
/// All inputs are driven concurrently. This is the N-ary counterpart of
/// [`PipelineExt::merge`] for a *homogeneous*
/// collection; interleave two differently-typed pipelines with `merge` (no
/// allocation), or [`boxed`](crate::PipelineExt::boxed) heterogeneous pipelines
/// into a common type first.
///
/// Implemented in terms of
/// [`flatten_buffered`](crate::PipelineExt::flatten_buffered) with a buffer
/// large enough to run them all at once, so it inherits that combinator's
/// subexecutor behavior.
pub fn merge_all<II>(pipelines: II) -> Flatten<Iter<std::vec::IntoIter<II::Item>>>
where
    II: IntoIterator,
    II::Item: Pipeline,
{
    let pipelines: Vec<II::Item> = pipelines.into_iter().collect();
    // `flatten_buffered` requires a non-zero buffer; an empty input still needs 1.
    let n = pipelines.len().max(1);
    iter(pipelines).flatten_buffered(n)
}

impl<P1: std::fmt::Debug, P2: std::fmt::Debug> std::fmt::Debug for Merge<P1, P2> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Merge")
            .field("first", &self.first)
            .field("second", &self.second)
            .field("flip", &self.flip)
            .finish()
    }
}
