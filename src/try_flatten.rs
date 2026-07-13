use crate::subexecutor::settle;
use crate::Pipeline;
use pin_project::pin_project;
use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that flattens a fallible pipeline of fallible pipelines,
/// sequentially.
///
/// The outer pipeline yields `Result<Inner, E>`, where each `Inner` is itself a
/// pipeline of `Result<U, E>` (a [`TryPipeline`](crate::TryPipeline) with the
/// same error type). Each `Ok(Inner)` is drained in turn; an outer `Err(e)` is
/// yielded as a standalone `Err(e)` item in its source position. Inner errors
/// pass straight through. Nothing is short-circuited here — that is the
/// downstream terminal's job.
///
/// One inner pipeline is active at a time (source order is preserved). The inner
/// pipeline is heap-pinned (`Box::pin`) and driven via [`Pipeline::poll`] on
/// every poll, maintaining the subexecutor invariant.
///
/// Returned by [`TryPipelineExt::try_flatten`](crate::TryPipelineExt::try_flatten).
#[pin_project]
pub struct TryFlatten<P, P2>
where
    P2: Pipeline,
{
    #[pin]
    outer: P,
    inner: Option<Pin<Box<P2>>>,
    ready: VecDeque<P2::Item>,
}

impl<P, P2: Pipeline> TryFlatten<P, P2> {
    pub(crate) fn new(outer: P) -> Self {
        TryFlatten {
            outer,
            inner: None,
            ready: VecDeque::new(),
        }
    }
}

impl<P, E, U, P2> Pipeline for TryFlatten<P, P2>
where
    P: Pipeline<Item = Result<P2, E>>,
    P2: Pipeline<Item = Result<U, E>>,
{
    type Item = P2::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        // Always drive the outer pipeline to keep its internal futures alive.
        let outer_poll = this.outer.as_mut().poll(cx);

        loop {
            if this.inner.is_some() {
                // Drive the current inner pipeline and drain its items.
                let inner = this.inner.as_mut().unwrap();
                let inner_poll = inner.as_mut().poll(cx);
                while let Some(item) = inner.as_mut().next(cx) {
                    this.ready.push_back(item);
                }
                if inner_poll.is_ready() {
                    // Inner exhausted: drop it and move on to the next outer item.
                    *this.inner = None;
                } else {
                    // Inner still active; can't advance to the next outer item
                    // yet (one inner at a time).
                    break;
                }
            } else {
                // No active inner: pull the next outer item.
                match this.outer.as_mut().next(cx) {
                    Some(Ok(new_inner)) => *this.inner = Some(Box::pin(new_inner)),
                    // Error-transparent: yield the outer Err in its position.
                    Some(Err(e)) => this.ready.push_back(Err(e)),
                    None => break,
                }
            }
        }

        settle(this.inner.is_some() || !this.ready.is_empty(), outer_poll)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let item = this.ready.pop_front();
        if item.is_some() {
            cx.waker().wake_by_ref();
        }
        item
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Already-extracted items form a floor; items still inside the active
        // inner pipeline, plus the outer's unknown expansion, are not counted.
        (self.ready.len(), None)
    }
}

impl<P, P2> std::fmt::Debug for TryFlatten<P, P2>
where
    P: std::fmt::Debug,
    P2: Pipeline,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryFlatten")
            .field("outer", &self.outer)
            .field("active", &self.inner.is_some())
            .field("ready", &self.ready.len())
            .finish_non_exhaustive()
    }
}
