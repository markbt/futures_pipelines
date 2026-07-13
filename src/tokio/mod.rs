//! Tokio-runtime extensions, behind the `tokio` feature.
//!
//! Everything in this module needs a running Tokio runtime. The
//! [`PipelineTokioExt`] trait adds runtime-dependent combinators (`timeout`,
//! `throttle`, `chunks_timeout`, `into_stream_spawned`); free functions provide
//! tokio sources ([`interval`], [`from_receiver`]) and the spawned stream bridge
//! ([`from_stream_spawned`]). Plain names are used throughout — the module path
//! and the feature gate signal the tokio dependency.
//!
//! `watch`/`broadcast` sources are intentionally not provided (to avoid a
//! `tokio-stream` dependency); bridge them yourself with
//! [`from_stream`](crate::from_stream()), e.g.
//! `from_stream(tokio_stream::wrappers::WatchStream::new(rx))`.
//!
//! Within this module the extern `tokio` crate is referenced as `::tokio` (with
//! a leading `::`) so it is never confused with this module.

use crate::Pipeline;
use futures_util::Stream;
use std::task::Poll;
use std::time::Duration;

mod chunks_timeout;
mod sources;
mod spawned;
mod throttle;
mod timeout;

pub use chunks_timeout::ChunksTimeout;
pub use sources::{from_receiver, interval, Interval};
pub use spawned::from_stream_spawned;
pub use throttle::Throttle;
pub use timeout::Timeout;

/// Extension methods for a [`Pipeline`] that require a Tokio runtime. See the
/// [module docs](self). Import alongside [`PipelineExt`](crate::PipelineExt).
pub trait PipelineTokioExt: Pipeline + Sized {
    /// Require each item to arrive within `dur` of the previous one (or of the
    /// start), yielding `Err(Elapsed)` for any gap that is too long and then
    /// continuing.
    ///
    /// The output item is `Result<Self::Item, Elapsed>`, so the result is a
    /// [`TryPipeline`](crate::TryPipeline). See [`Timeout`].
    fn timeout(self, dur: Duration) -> Timeout<Self> {
        Timeout::new(self, dur)
    }

    /// Group items into `Vec`s of at most `max`, flushing a partial batch if
    /// `dur` passes since its first item (or when the source ends).
    ///
    /// See [`ChunksTimeout`].
    ///
    /// # Panics
    ///
    /// Panics if `max` is zero.
    fn chunks_timeout(self, max: usize, dur: Duration) -> ChunksTimeout<Self> {
        ChunksTimeout::new(self, max, dur)
    }

    /// Enforce a minimum delay of `dur` between delivered items (the first item
    /// is not delayed).
    ///
    /// See [`Throttle`].
    fn throttle(self, dur: Duration) -> Throttle<Self> {
        Throttle::new(self, dur)
    }

    /// Adapt this pipeline into a [`futures::Stream`](futures_util::Stream) by
    /// spawning a task on the current Tokio runtime that drives it independently
    /// and forwards items over a bounded channel.
    ///
    /// Unlike [`into_stream`](crate::ext::PipelineExt::into_stream), the pipeline
    /// is driven by its own task on its own schedule — it keeps making progress
    /// even if the resulting `Stream` is handed to code that doesn't poll it
    /// promptly. `buffer` bounds how far the driving task can run ahead of the
    /// consumer.
    ///
    /// Requires `Send + 'static` because the pipeline is moved onto a spawned
    /// task, and a Tokio runtime context to call from.
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero, or if called outside a Tokio runtime context
    /// (same as `tokio::spawn`).
    fn into_stream_spawned(self, buffer: usize) -> impl Stream<Item = Self::Item>
    where
        Self: Send + 'static,
        Self::Item: Send + 'static,
    {
        assert!(buffer > 0, "buffer must be greater than zero");
        let (tx, rx) = ::tokio::sync::mpsc::channel(buffer);
        ::tokio::spawn(async move {
            let mut p = std::pin::pin!(self);
            loop {
                let (poll_state, batch) = std::future::poll_fn(|cx| {
                    let poll_state = p.as_mut().poll(cx);
                    let mut batch = Vec::new();
                    while let Some(item) = p.as_mut().next(cx) {
                        batch.push(item);
                    }
                    if batch.is_empty() && poll_state.is_pending() {
                        Poll::Pending
                    } else {
                        Poll::Ready((poll_state, batch))
                    }
                })
                .await;

                for item in batch {
                    if tx.send(item).await.is_err() {
                        return;
                    }
                }

                if poll_state.is_ready() {
                    break;
                }
            }
        });
        spawned::ReceiverStream::new(rx)
    }
}

impl<P: Pipeline> PipelineTokioExt for P {}
