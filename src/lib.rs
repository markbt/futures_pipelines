//! A replacement for [`futures::Stream`](futures_util::Stream) that solves the *subexecutor problem*.
//!
//! ## Where to look
//!
//! The API is mostly methods on a couple of extension traits — start with those
//! rather than the long list of per-combinator modules below:
//!
//! * [`PipelineExt`] — the core combinators (`map`, `filter`, `then`,
//!   `then_buffered`, `buffered`, `flat_map`, `zip`, `merge`, …) and terminals
//!   (`collect`, `fold`, `drain`, …), plus the `into_stream` / `from_stream`
//!   bridges. Bring it into scope to call any of them.
//! * [`TryPipelineExt`] — the `try_*` combinators for pipelines whose item is a
//!   `Result` (see [`TryPipeline`]).
#![cfg_attr(
    feature = "tokio",
    doc = concat!(
        "* [`PipelineTokioExt`](crate::tokio::PipelineTokioExt) — runtime-dependent ",
        "adaptors (`timeout`, `chunks_timeout`, `throttle`, `into_stream_spawned`) ",
        "plus the sources [`interval`](crate::tokio::interval) / ",
        "[`from_receiver`](crate::tokio::from_receiver) / ",
        "[`from_stream_spawned`](crate::tokio::from_stream_spawned), behind the ",
        "`tokio` feature.",
    )
)]
//!
//! Sources (where a pipeline starts) are free functions:
//! [`iter`](crate::iter()) for a sync iterator, [`unfold`](crate::unfold()) and
//! [`try_unfold`](crate::try_unfold()) for async generators, and
//! [`from_stream`](crate::from_stream()) to wrap a
//! [`futures::Stream`](futures_util::Stream).
//!
//! ## The problem
//!
//! A stream chain such as `source.buffered(N).then(slow_fn)` stalls the buffered
//! stage whenever `then` is waiting for its current future to complete. This
//! happens because [`futures::Stream::poll_next`](futures_util::Stream::poll_next) conflates two
//! duties — driving internal futures and delivering items — so a combinator that
//! has nothing to yield simply returns `Poll::Pending` without advancing anything
//! inside it.
//!
//! The problem is described in detail in [Barbara's
//! story](https://rust-lang.github.io/wg-async/vision/submitted_stories/status_quo/barbara_battles_buffered_streams.html).
//!
//! ## The solution: split `poll` from `next`
//!
//! [`Pipeline`] gives each combinator two methods:
//!
//! * **[`poll`](Pipeline::poll)** — drives all internal futures (the
//!   *subexecutor* role). Returns `Poll::Ready(())` only when the pipeline is
//!   fully exhausted.
//! * **[`next`](Pipeline::next)** — retrieves the next already-computed item
//!   without driving any futures.
//!
//! Every combinator that holds buffered futures calls `inner.poll()` at the
//! start of its own `poll()`, unconditionally. This ensures inner stages always
//! make progress regardless of what the outer stage is doing.
//!
//! ## Quick example
//!
//! ```rust,no_run
//! use futures_pipelines::{iter, PipelineExt};
//! use std::time::Duration;
//!
//! # #[tokio::main] async fn main() {
//! iter(1u64..=8)
//!     .then_buffered(3, |v| async move {
//!         tokio::time::sleep(Duration::from_millis(20 * v)).await;
//!         v
//!     })
//!     .then(|v| async move {
//!         tokio::time::sleep(Duration::from_millis(100 * v)).await;
//!         v
//!     })
//!     .drain()
//!     .await;
//! # }
//! ```
//!
//! ## Fallible pipelines
//!
//! A pipeline whose item is a `Result<T, E>` is a [`TryPipeline`], and
//! [`TryPipelineExt`] adds the `try_*` combinators — the analogue of
//! [`futures::TryStreamExt`](futures_util::TryStreamExt). Because an error is
//! just an ordinary `Err` item on the `next()` channel, the `poll`/`next`
//! protocol is unchanged: the *adaptors* (`map_ok`, `and_then`, …) are
//! **error-transparent** (they pass `Err` through and never cancel sibling
//! in-flight futures), and only the *terminals* (`try_fold`, `try_collect`,
//! `try_for_each`, …) short-circuit on the first `Err`. Import
//! [`TryPipelineExt`] alongside [`PipelineExt`]; the method names don't collide.

use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

pub mod all;
pub mod and_then;
pub mod and_then_buffered;
pub mod and_then_buffered_unordered;
pub mod any;
pub mod chain;
pub mod chunks;
pub mod cycle;
pub mod drain;
pub mod either_pipeline;
pub mod elapsed;
pub mod enumerate;
pub mod err_into;
pub mod ext;
pub mod filter;
pub mod filter_async;
pub mod filter_map;
pub mod filter_map_async;
pub mod find;
pub mod find_map;
pub mod flat_map;
pub mod flat_map_buffered;
pub mod fold;
pub mod fold_async;
pub mod from_stream;
pub mod fuse;
pub mod inspect;
pub mod inspect_err;
pub mod inspect_ok;
pub mod into_stream;
pub mod iter;
pub mod map;
pub mod map_err;
pub mod map_ok;
pub mod merge;
pub mod nth;
pub mod or_else;
pub mod peekable;
pub mod position;
pub mod scan;
pub mod scan_async;
pub mod skip;
pub mod skip_while;
pub mod skip_while_async;
mod subexecutor;
pub mod take;
pub mod take_until;
pub mod take_while;
pub mod take_while_async;
pub mod then;
pub mod then_buffered;
pub mod then_buffered_unordered;
#[cfg(feature = "tokio")]
pub mod tokio;
pub mod try_ext;
pub mod try_filter;
pub mod try_filter_async;
pub mod try_filter_map;
pub mod try_filter_map_async;
pub mod try_flatten;
pub mod try_fold;
pub mod try_fold_async;
pub mod try_next;
pub mod try_pipeline;
pub mod try_skip_while;
pub mod try_skip_while_async;
pub mod try_take_while;
pub mod try_take_while_async;
pub mod try_unfold;
pub mod unfold;
pub mod zip;

pub use all::All;
pub use and_then::AndThen;
pub use and_then_buffered::{AndThenBuffered, TryBuffered};
pub use and_then_buffered_unordered::{AndThenBufferedUnordered, TryBufferedUnordered};
pub use any::Any;
pub use chain::Chain;
pub use chunks::Chunks;
pub use cycle::Cycle;
pub use drain::Drain;
pub use either::Either;
pub use elapsed::Elapsed;
pub use enumerate::Enumerate;
pub use err_into::ErrInto;
pub use ext::PipelineExt;
pub use filter::Filter;
pub use filter_async::FilterAsync;
pub use filter_map::FilterMap;
pub use filter_map_async::FilterMapAsync;
pub use find::Find;
pub use find_map::FindMap;
pub use flat_map::FlatMap;
pub use flat_map_buffered::{FlatMapBuffered, Flatten};
pub use fold::Fold;
pub use fold_async::FoldAsync;
pub use from_stream::{from_stream, FromStream};
pub use fuse::Fuse;
pub use inspect::Inspect;
pub use inspect_err::InspectErr;
pub use inspect_ok::InspectOk;
pub use into_stream::IntoStream;
pub use iter::{iter, Iter};
pub use map::Map;
pub use map_err::MapErr;
pub use map_ok::MapOk;
pub use merge::{merge_all, Merge};
pub use nth::Nth;
pub use or_else::OrElse;
pub use peekable::Peekable;
pub use position::Position;
pub use scan::Scan;
pub use scan_async::ScanAsync;
pub use skip::Skip;
pub use skip_while::SkipWhile;
pub use skip_while_async::SkipWhileAsync;
pub use take::Take;
pub use take_until::TakeUntil;
pub use take_while::TakeWhile;
pub use take_while_async::TakeWhileAsync;
pub use then::Then;
pub use then_buffered::{Buffered, ThenBuffered};
pub use then_buffered_unordered::{BufferedUnordered, ThenBufferedUnordered};
pub use try_ext::TryPipelineExt;
pub use try_filter::TryFilter;
pub use try_filter_async::TryFilterAsync;
pub use try_filter_map::TryFilterMap;
pub use try_filter_map_async::TryFilterMapAsync;
pub use try_flatten::TryFlatten;
pub use try_fold::TryFold;
pub use try_fold_async::TryFoldAsync;
pub use try_next::TryNext;
pub use try_pipeline::TryPipeline;
pub use try_skip_while::TrySkipWhile;
pub use try_skip_while_async::TrySkipWhileAsync;
pub use try_take_while::TryTakeWhile;
pub use try_take_while_async::TryTakeWhileAsync;
pub use try_unfold::{try_unfold, TryUnfold};
pub use unfold::{unfold, Unfold};
pub use zip::Zip;

/// A pipeline of lazily-produced async items.
///
/// Unlike [`futures::Stream`](futures_util::Stream), `Pipeline` separates two concerns:
///
/// * [`poll`](Pipeline::poll) drives internal futures and signals when the
///   pipeline is completely done.
/// * [`next`](Pipeline::next) retrieves an already-computed item without
///   blocking.
///
/// **Calling convention**: callers must invoke `poll` before each round of
/// `next` calls. Combinators that wrap another pipeline *must* call
/// `inner.poll(cx)` unconditionally at the start of their own `poll` — this
/// is the invariant that prevents the subexecutor problem.
pub trait Pipeline {
    type Item;

    /// Drive all internal futures and report overall completion.
    ///
    /// Returns `Poll::Ready(())` when the pipeline is exhausted: the upstream
    /// source is done *and* every buffered future has settled. Returns
    /// `Poll::Pending` otherwise, having registered any necessary wakers.
    ///
    /// This method does not yield items; it only advances internal state.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()>;

    /// Retrieve the next already-computed item, if one is available.
    ///
    /// Returns `Some(item)` when an item is ready, or `None` when the pipeline
    /// is either not yet ready or fully exhausted. Never drives futures.
    ///
    /// **`None` does not mean "exhausted".** It is ambiguous between "no item
    /// available this turn" and "the pipeline is done"; the two are
    /// distinguished only by [`poll`](Pipeline::poll), which returns
    /// `Ready(())` exactly when the pipeline is exhausted. Callers must follow
    /// the calling convention — call `poll` each turn, then drain `next` until
    /// it returns `None` — and must **not** treat a `None` from `next` alone as
    /// end-of-stream, or they will terminate early on a pipeline that is merely
    /// waiting for internal futures to settle.
    ///
    /// Implementations must call `cx.waker().wake_by_ref()` when returning
    /// `Some`, so that the caller is re-polled to collect subsequent items.
    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item>;

    /// An estimate of the number of items the pipeline will still yield.
    ///
    /// Returns `(lower, Some(upper))`, or `(lower, None)` when there is no known
    /// upper bound. The count includes items already buffered inside the
    /// pipeline but not yet delivered by [`next`](Pipeline::next).
    ///
    /// As with [`Iterator::size_hint`], this is a best-effort hint for
    /// optimization (e.g. pre-allocating a collection); it must never be relied
    /// on for correctness. The default returns `(0, None)`, which is correct for
    /// any pipeline.
    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, None)
    }
}

/// Lets a boxed, type-erased pipeline (e.g. `dyn Pipeline<Item = T>`) be used
/// anywhere a `Pipeline` is expected. See [`PipelineExt::boxed`].
impl<P: Pipeline + ?Sized> Pipeline for Pin<Box<P>> {
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.get_mut().as_mut().poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        self.get_mut().as_mut().next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (**self).size_hint()
    }
}
