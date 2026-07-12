use crate::{from_stream, Pipeline};
use futures_util::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::mpsc;

/// Wraps a [`tokio::sync::mpsc::Receiver`] as a [`futures::Stream`](futures_util::Stream), so it
/// can feed the existing [`from_stream`] bridge. `Receiver` doesn't need
/// structural pinning for `poll_recv`, so no `#[pin_project]` is needed.
pub(crate) struct ReceiverStream<T> {
    rx: mpsc::Receiver<T>,
}

impl<T> ReceiverStream<T> {
    pub(crate) fn new(rx: mpsc::Receiver<T>) -> Self {
        ReceiverStream { rx }
    }
}

impl<T> Stream for ReceiverStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.rx.poll_recv(cx)
    }
}

/// Create a pipeline by spawning a task on the current Tokio runtime that
/// drains `stream` independently and forwards items over a bounded channel.
///
/// Unlike [`from_stream()`], the wrapped stream is driven by its own task on
/// its own schedule — it keeps making progress even if whatever consumes
/// the returned pipeline never polls it, closing the gap the baseline
/// bridge leaves open when a lazy combinator is buried inside the stream
/// chain. `buffer` bounds how far the driving task can run ahead of the
/// consumer (the same backpressure knob as
/// [`PipelineExt::then_buffered`](crate::ext::PipelineExt::then_buffered)'s
/// `buffer`).
///
/// Requires `Send + 'static` because the stream is moved onto a spawned
/// task, and a Tokio runtime context to call from.
///
/// # Panics
///
/// Panics if `buffer` is zero, or if called outside a Tokio runtime context
/// (same as `tokio::spawn`).
pub fn from_stream_tokio_spawned<S>(stream: S, buffer: usize) -> impl Pipeline<Item = S::Item>
where
    S: Stream + Send + 'static,
    S::Item: Send + 'static,
{
    assert!(buffer > 0, "buffer must be greater than zero");
    let (tx, rx) = mpsc::channel(buffer);
    tokio::spawn(async move {
        let mut stream = std::pin::pin!(stream);
        while let Some(item) = futures_util::StreamExt::next(&mut stream).await {
            if tx.send(item).await.is_err() {
                break;
            }
        }
    });
    from_stream(ReceiverStream::new(rx))
}
