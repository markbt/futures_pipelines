use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A [`Future`] that drives a [`Pipeline`] to completion, discarding all items.
///
/// Returned by [`PipelineExt::drain`](crate::PipelineExt::drain).
#[pin_project]
pub struct Drain<P: Pipeline>(#[pin] P);

impl<P: Pipeline> Drain<P> {
    pub(crate) fn new(pipeline: P) -> Self {
        Drain(pipeline)
    }
}

impl<P: Pipeline> Future for Drain<P> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.0.as_mut().poll(cx);
        while let Some(item) = this.0.as_mut().next(cx) {
            drop(item);
        }
        inner_poll
    }
}

impl<P: Pipeline + std::fmt::Debug> std::fmt::Debug for Drain<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Drain").field(&self.0).finish()
    }
}
