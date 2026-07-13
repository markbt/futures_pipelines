use crate::Pipeline;
use futures_util::Stream;
use pin_project::pin_project;
use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Adapts a [`futures::Stream`](futures_util::Stream) into a [`Pipeline`].
///
/// `poll()` drains `poll_next()` into a buffer until it returns `Pending` or
/// signals the end, and — per the `Pipeline` invariant — any well-behaved
/// combinator downstream of this bridge will call that `poll()`
/// unconditionally on every tick, regardless of what it's otherwise busy
/// with. That's actually enough to keep a single wrapped stream lively even
/// if it's internally complex (e.g. `futures::StreamExt::buffered`), because
/// a stream combinator *does* drive whatever futures it's holding whenever
/// its own `poll_next` runs — it just doesn't proactively call *its own*
/// upstream's `poll_next` unless it wants a new item.
///
/// What this bridge can't fix is staleness caused by a lazy combinator
/// buried *inside* the wrapped stream chain itself — e.g. a Stream-side
/// `.then()` that won't re-poll its own upstream while its current future
/// is in flight. No amount of eager polling from outside can undo that
/// stage's own decision not to ask its upstream for progress; the fix has
/// to happen before the stream is handed to `from_stream()`, not after.
///
/// Returned by [`from_stream`].
#[pin_project]
pub struct FromStream<S: Stream> {
    #[pin]
    stream: S,
    ready: VecDeque<S::Item>,
    done: bool,
}

/// Create a pipeline that drains a [`futures::Stream`](futures_util::Stream).
///
/// See [`FromStream`].
pub fn from_stream<S: Stream>(stream: S) -> FromStream<S> {
    FromStream {
        stream,
        ready: VecDeque::new(),
        done: false,
    }
}

impl<S: Stream> Pipeline for FromStream<S> {
    type Item = S::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        if !*this.done {
            loop {
                match this.stream.as_mut().poll_next(cx) {
                    Poll::Ready(Some(item)) => this.ready.push_back(item),
                    Poll::Ready(None) => {
                        // Don't poll a possibly-unfused stream again after
                        // it's signaled the end.
                        *this.done = true;
                        break;
                    }
                    Poll::Pending => return Poll::Pending,
                }
            }
        }

        if this.ready.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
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
        let buffered = self.ready.len();
        if self.done {
            // Stream is exhausted; only the buffered items remain.
            return (buffered, Some(buffered));
        }
        let (lo, hi) = self.stream.size_hint();
        (
            lo.saturating_add(buffered),
            hi.map(|h| h.saturating_add(buffered)),
        )
    }
}

impl<S> std::fmt::Debug for FromStream<S>
where
    S: Stream + std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FromStream")
            .field("stream", &self.stream)
            .field("done", &self.done)
            .field("buffered", &self.ready.len())
            .finish_non_exhaustive()
    }
}
