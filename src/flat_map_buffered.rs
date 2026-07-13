use crate::subexecutor::settle;
use crate::Pipeline;
use pin_project::pin_project;
use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that maps each item to an inner [`Pipeline`] and drives
/// up to `buffer` of them concurrently, yielding their items as they become
/// available.
///
/// All active inner pipelines are driven unconditionally in every `poll()`
/// call, maintaining the subexecutor invariant even when a downstream
/// sequential stage is busy.
///
/// Inner pipelines are heap-pinned (`Box::pin`) so the outer `Vec` can grow
/// without invalidating them.
///
/// Used by:
/// - [`PipelineExt::flat_map_buffered`](crate::PipelineExt::flat_map_buffered) — maps items to inner pipelines
/// - [`PipelineExt::flatten`](crate::PipelineExt::flatten) — identity map, buffer = 1 (sequential)
/// - [`PipelineExt::flatten_buffered`](crate::PipelineExt::flatten_buffered) — identity map, arbitrary buffer
#[pin_project]
pub struct FlatMapBuffered<P, F, P2>
where
    P2: Pipeline,
{
    #[pin]
    outer: P,
    func: F,
    inners: Vec<Pin<Box<P2>>>,
    ready: VecDeque<P2::Item>,
    buffer: usize,
}

/// The pipeline type returned by [`PipelineExt::flatten`](crate::PipelineExt::flatten)
/// and [`PipelineExt::flatten_buffered`](crate::PipelineExt::flatten_buffered):
/// a [`FlatMapBuffered`] whose mapping function is the identity over `P`'s
/// (pipeline) items.
pub type Flatten<P> =
    FlatMapBuffered<P, fn(<P as Pipeline>::Item) -> <P as Pipeline>::Item, <P as Pipeline>::Item>;

impl<P, F, P2> FlatMapBuffered<P, F, P2>
where
    P2: Pipeline,
{
    pub(crate) fn new(outer: P, func: F, buffer: usize) -> Self {
        assert!(buffer > 0, "buffer must be greater than zero");
        FlatMapBuffered {
            outer,
            func,
            inners: Vec::new(),
            ready: VecDeque::new(),
            buffer,
        }
    }
}

impl<P, F, P2> Pipeline for FlatMapBuffered<P, F, P2>
where
    P: Pipeline,
    F: FnMut(P::Item) -> P2,
    P2: Pipeline,
{
    type Item = P2::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        // Always drive outer to keep its internal futures alive.
        let outer_poll = this.outer.as_mut().poll(cx);

        // Fill available inner slots and drive every active inner pipeline,
        // repeating until a pass frees no slots. A freshly filled inner must
        // be driven within the same poll() call (not just pushed and left
        // for next time), otherwise its internal futures never register a
        // waker and the pipeline deadlocks.
        loop {
            while this.inners.len() < *this.buffer {
                if let Some(item) = this.outer.as_mut().next(cx) {
                    this.inners.push(Box::pin((this.func)(item)));
                } else {
                    break;
                }
            }

            let mut i = 0;
            let mut removed = false;
            while i < this.inners.len() {
                let inner = &mut this.inners[i];
                let inner_poll = inner.as_mut().poll(cx);
                while let Some(item) = inner.as_mut().next(cx) {
                    this.ready.push_back(item);
                }
                if inner_poll.is_ready() {
                    // swap_remove is O(1); cross-pipeline item order is not guaranteed.
                    this.inners.swap_remove(i);
                    removed = true;
                } else {
                    i += 1;
                }
            }

            // Nothing freed up this pass; further looping would not make
            // progress, so stop and let a future wakeup drive us again.
            if !removed {
                break;
            }
        }

        // Do not self-wake here: waking belongs to next() (see below). A
        // downstream sequential stage (e.g. Then) may leave items sitting in
        // `ready` for a while without draining them, and an unconditional
        // wake_by_ref here would busy-loop forever waiting for that drain,
        // starving paused-time tests of any clock advancement.
        //
        // Stay Pending while any inner pipeline is active or items are
        // buffered; only propagate outer's completion once both are empty.
        settle(
            !this.inners.is_empty() || !this.ready.is_empty(),
            outer_poll,
        )
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P2::Item> {
        let this = self.project();
        let item = this.ready.pop_front();
        if item.is_some() {
            cx.waker().wake_by_ref();
        }
        item
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Already-extracted items form a floor; items still inside active
        // inner pipelines, plus the outer's unknown expansion, are not counted.
        (self.ready.len(), None)
    }
}

impl<P, F, P2> std::fmt::Debug for FlatMapBuffered<P, F, P2>
where
    P: std::fmt::Debug,
    P2: Pipeline,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlatMapBuffered")
            .field("outer", &self.outer)
            .field("buffer", &self.buffer)
            .field("active", &self.inners.len())
            .field("ready", &self.ready.len())
            .finish_non_exhaustive()
    }
}
