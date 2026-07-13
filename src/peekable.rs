use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that buffers one item ahead, allowing the next item to be
/// inspected without consuming it.
///
/// Call [`peek`](Peekable::peek) to borrow the next item. The item is still
/// returned by the next call to [`Pipeline::next`].
///
/// `peek` returns the item that is already in the buffer from the most recent
/// `poll` call. If `poll` has not yet been called — or the buffer was consumed
/// and `poll` has not been called again — `peek` returns `None`.
///
/// Returned by [`PipelineExt::peekable`](crate::PipelineExt::peekable).
#[pin_project]
pub struct Peekable<P: Pipeline> {
    #[pin]
    inner: P,
    buf: Option<P::Item>,
}

impl<P: Pipeline> Peekable<P> {
    pub(crate) fn new(inner: P) -> Self {
        Peekable { inner, buf: None }
    }

    /// Borrow the next item without consuming it.
    ///
    /// Returns `None` if no item is buffered. Call `poll` to fill the buffer.
    pub fn peek(self: Pin<&mut Self>) -> Option<&P::Item> {
        self.project().buf.as_ref()
    }
}

impl<P: Pipeline> Pipeline for Peekable<P> {
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);
        if this.buf.is_none() {
            *this.buf = this.inner.as_mut().next(cx);
        }
        // Don't wake_by_ref() here: waking belongs to next() (only when it
        // actually returns Some, see below). A downstream sequential stage
        // may leave the buffered item undrained for a while by design —
        // waking unconditionally here would busy-loop forever waiting for
        // that drain, starving paused-time clocks of any advancement.
        if this.buf.is_some() {
            return Poll::Pending;
        }
        inner_poll
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P::Item> {
        let this = self.project();
        if let Some(item) = this.buf.take() {
            cx.waker().wake_by_ref();
            return Some(item);
        }
        this.inner.next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let extra = self.buf.is_some() as usize;
        let (lo, hi) = self.inner.size_hint();
        (
            lo.saturating_add(extra),
            hi.map(|h| h.saturating_add(extra)),
        )
    }
}

impl<P> std::fmt::Debug for Peekable<P>
where
    P: Pipeline + std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Peekable")
            .field("inner", &self.inner)
            .field("peeked", &self.buf.is_some())
            .finish_non_exhaustive()
    }
}

impl<P> Clone for Peekable<P>
where
    P: Pipeline + Clone,
    P::Item: Clone,
{
    fn clone(&self) -> Self {
        Peekable {
            inner: self.inner.clone(),
            buf: self.buf.clone(),
        }
    }
}
