use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that repeats a cloneable source pipeline endlessly.
///
/// When a repetition exhausts, a fresh clone of the source replaces it and is
/// driven within the same `poll()` call, so its internal futures register a
/// waker immediately. If a repetition exhausts without ever yielding an item,
/// the source is empty and always will be, so `poll()` reports `Ready(())`
/// instead of restarting — mirroring `Iterator::cycle` on an empty source, and
/// avoiding an infinite restart loop (a fresh repetition is never `Ready` on
/// its first poll, so restarting on every `Ready` would oscillate forever).
///
/// Returned by [`PipelineExt::cycle`](crate::PipelineExt::cycle).
#[pin_project]
pub struct Cycle<P: Clone> {
    source: P,
    #[pin]
    current: P,
    yielded: bool,
}

impl<P: Clone> Cycle<P> {
    pub(crate) fn new(source: P) -> Self {
        let current = source.clone();
        Cycle {
            source,
            current,
            yielded: false,
        }
    }
}

impl<P> Pipeline for Cycle<P>
where
    P: Pipeline + Clone,
{
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        loop {
            if !this.current.as_mut().poll(cx).is_ready() {
                return Poll::Pending;
            }
            if !*this.yielded {
                return Poll::Ready(());
            }
            this.current.set(this.source.clone());
            *this.yielded = false;
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let item = this.current.next(cx);
        if item.is_some() {
            *this.yielded = true;
        }
        item
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Mirrors `Iterator::cycle`: an empty source stays empty, anything
        // non-empty repeats without bound.
        match self.source.size_hint() {
            (0, Some(0)) => (0, Some(0)),
            (0, _) => (0, None),
            _ => (usize::MAX, None),
        }
    }
}

impl<P: Clone + std::fmt::Debug> std::fmt::Debug for Cycle<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cycle")
            .field("source", &self.source)
            .field("current", &self.current)
            .field("yielded", &self.yielded)
            .finish()
    }
}
