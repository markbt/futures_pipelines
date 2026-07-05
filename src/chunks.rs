use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that groups items into chunks of at most `size` items.
///
/// Each call to `next` yields a `Vec` of exactly `size` items, except
/// possibly the last chunk, which may be smaller if the source is exhausted
/// before a full chunk is assembled.
///
/// Returned by [`PipelineExt::chunks`](crate::ext::PipelineExt::chunks).
#[pin_project]
pub struct Chunks<P: Pipeline> {
    #[pin]
    inner: P,
    size: usize,
    buf: Vec<P::Item>,
    inner_done: bool,
}

impl<P: Pipeline> Chunks<P> {
    pub(crate) fn new(inner: P, size: usize) -> Self {
        assert!(size > 0, "chunk size must be greater than zero");
        Chunks {
            inner,
            size,
            buf: Vec::new(),
            inner_done: false,
        }
    }
}

impl<P: Pipeline> Pipeline for Chunks<P> {
    type Item = Vec<P::Item>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if !*this.inner_done {
            let inner_poll = this.inner.as_mut().poll(cx);
            if inner_poll.is_ready() {
                *this.inner_done = true;
            }
            while this.buf.len() < *this.size {
                if let Some(item) = this.inner.as_mut().next(cx) {
                    this.buf.push(item);
                } else {
                    break;
                }
            }
        }

        if this.buf.len() >= *this.size || (*this.inner_done && !this.buf.is_empty()) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if *this.inner_done {
            return Poll::Ready(());
        }
        Poll::Pending
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Vec<P::Item>> {
        let this = self.project();
        if this.buf.len() >= *this.size {
            let chunk: Vec<_> = this.buf.drain(..*this.size).collect();
            cx.waker().wake_by_ref();
            Some(chunk)
        } else if *this.inner_done && !this.buf.is_empty() {
            let chunk: Vec<_> = this.buf.drain(..).collect();
            cx.waker().wake_by_ref();
            Some(chunk)
        } else {
            None
        }
    }
}
