use crate::{from_stream, Pipeline};
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

/// An infinite pipeline that yields a [`tokio::time::Instant`](::tokio::time::Instant)
/// on a fixed period.
///
/// The first tick completes immediately, then one every `period`. Because it
/// never ends, pair it with [`take`](crate::PipelineExt::take) or
/// [`take_until`](crate::PipelineExt::take_until). Created by [`interval`].
#[pin_project]
pub struct Interval {
    // `Interval::poll_tick` takes `&mut self`, so no structural pinning is needed.
    interval: ::tokio::time::Interval,
    next: Option<::tokio::time::Instant>,
}

/// Create a pipeline that ticks every `period` (the first tick is immediate).
///
/// See [`Interval`].
pub fn interval(period: Duration) -> Interval {
    Interval {
        interval: ::tokio::time::interval(period),
        next: None,
    }
}

impl Pipeline for Interval {
    type Item = ::tokio::time::Instant;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        if this.next.is_none() {
            if let Poll::Ready(instant) = this.interval.poll_tick(cx) {
                *this.next = Some(instant);
            }
        }
        // An interval never completes.
        Poll::Pending
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let tick = this.next.take();
        if tick.is_some() {
            cx.waker().wake_by_ref();
        }
        tick
    }
}

/// Create a pipeline that yields items received on a
/// [`tokio::sync::mpsc::Receiver`](::tokio::sync::mpsc::Receiver), ending when
/// the channel is closed (all senders dropped and the buffer drained).
///
/// Bridges the channel through [`from_stream`](crate::from_stream()); a channel receiver is a leaf
/// source with no internal laziness, so it stays prompt as long as the pipeline
/// is polled.
pub fn from_receiver<T>(rx: ::tokio::sync::mpsc::Receiver<T>) -> impl Pipeline<Item = T> {
    from_stream(super::spawned::ReceiverStream::new(rx))
}

impl std::fmt::Debug for Interval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Interval").finish_non_exhaustive()
    }
}
