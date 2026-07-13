use crate::all::All;
use crate::any::Any;
use crate::chain::Chain;
use crate::chunks::Chunks;
use crate::cycle::Cycle;
use crate::drain::Drain;
use crate::enumerate::Enumerate;
use crate::filter::Filter;
use crate::filter_async::FilterAsync;
use crate::filter_map::FilterMap;
use crate::filter_map_async::FilterMapAsync;
use crate::find::Find;
use crate::find_map::FindMap;
use crate::flat_map::FlatMap;
use crate::flat_map_buffered::{FlatMapBuffered, Flatten};
use crate::fold::Fold;
use crate::fold_async::FoldAsync;
use crate::fuse::Fuse;
use crate::inspect::Inspect;
use crate::into_stream::IntoStream;
use crate::map::Map;
use crate::merge::Merge;
use crate::nth::Nth;
use crate::peekable::Peekable;
use crate::position::Position;
use crate::scan::Scan;
use crate::scan_async::ScanAsync;
use crate::skip::Skip;
use crate::skip_while::SkipWhile;
use crate::skip_while_async::SkipWhileAsync;
use crate::take::Take;
use crate::take_until::TakeUntil;
use crate::take_while::TakeWhile;
use crate::take_while_async::TakeWhileAsync;
use crate::then::Then;
use crate::then_buffered::{Buffered, ThenBuffered};
use crate::then_buffered_unordered::{BufferedUnordered, ThenBufferedUnordered};
use crate::zip::Zip;
use crate::Pipeline;
use either::Either;
#[cfg(feature = "tokio")]
use futures_util::Stream;
use std::cmp::Ordering;
use std::future::Future;
use std::pin::Pin;
#[cfg(feature = "tokio")]
use std::task::Poll;

/// Extension methods for all [`Pipeline`] implementors.
///
/// Terminal methods come in two flavors by design. Those returning a named
/// type (e.g. [`Fold`], [`Any`], [`Nth`]) can be named and stored; the
/// convenience terminals returning `impl Future` (e.g. `collect`, `count`,
/// `min`/`max`, `for_each`) cannot be named — `await` them directly, or wrap
/// one in `Box::pin` if you genuinely need to store it.
pub trait PipelineExt: Pipeline + Sized {
    /// Consume all items, returning a [`Future`] that resolves when the
    /// pipeline is exhausted.
    fn drain(self) -> Drain<Self> {
        Drain::new(self)
    }

    /// Erase the concrete pipeline type behind a heap allocation, requiring
    /// the result to be [`Send`] so it can cross threads (e.g. be moved into
    /// a spawned task on a multi-threaded runtime).
    ///
    /// Use [`boxed_local`](Self::boxed_local) if the pipeline is not `Send`
    /// (e.g. it holds an `Rc`) and will only ever run on one thread.
    fn boxed<'a>(self) -> Pin<Box<dyn Pipeline<Item = Self::Item> + Send + 'a>>
    where
        Self: Sized + Send + 'a,
    {
        Box::pin(self)
    }

    /// Erase the concrete pipeline type behind a heap allocation, without
    /// requiring [`Send`].
    ///
    /// Useful when a function needs to return different pipeline chains
    /// depending on a runtime condition, or to avoid deeply nested generic
    /// types in a struct field. Use [`boxed`](Self::boxed) instead if the
    /// result needs to cross threads.
    fn boxed_local<'a>(self) -> Pin<Box<dyn Pipeline<Item = Self::Item> + 'a>>
    where
        Self: Sized + 'a,
    {
        Box::pin(self)
    }

    /// Repeat this pipeline endlessly, re-creating it from a clone of its
    /// initial state each time it exhausts.
    ///
    /// See [`Cycle`].
    fn cycle(self) -> Cycle<Self>
    where
        Self: Clone,
    {
        Cycle::new(self)
    }

    /// Wrap this pipeline as the left arm of an [`Either`], so it shares a
    /// type with a differently-typed pipeline returned from the right arm of
    /// the same runtime branch — without the heap allocation `boxed()`
    /// requires.
    fn left_pipeline<R>(self) -> Either<Self, R>
    where
        R: Pipeline<Item = Self::Item>,
    {
        Either::Left(self)
    }

    /// Wrap this pipeline as the right arm of an [`Either`]. See
    /// [`left_pipeline`](Self::left_pipeline).
    fn right_pipeline<L>(self) -> Either<L, Self>
    where
        L: Pipeline<Item = Self::Item>,
    {
        Either::Right(self)
    }

    /// Adapt this pipeline into a [`futures::Stream`](futures_util::Stream).
    ///
    /// See [`IntoStream`].
    fn into_stream(self) -> IntoStream<Self>
    where
        Self: Sized,
    {
        IntoStream { inner: self }
    }

    /// Adapt this pipeline into a [`futures::Stream`](futures_util::Stream) by spawning a task on
    /// the current Tokio runtime that drives it independently and forwards
    /// items over a bounded channel.
    ///
    /// Unlike [`into_stream`](Self::into_stream), the pipeline is driven by
    /// its own task on its own schedule — it keeps making progress even if
    /// the resulting `Stream` is handed to code that doesn't poll it
    /// promptly (a subexecutor-unsafe combinator stacked on top, or an
    /// external library that just doesn't poll eagerly). `buffer` bounds
    /// how far the driving task can run ahead of the consumer.
    ///
    /// Requires `Send + 'static` because the pipeline is moved onto a
    /// spawned task, and a Tokio runtime context to call from.
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero, or if called outside a Tokio runtime
    /// context (same as `tokio::spawn`).
    #[cfg(feature = "tokio")]
    fn into_stream_tokio_spawned(self, buffer: usize) -> impl Stream<Item = Self::Item>
    where
        Self: Sized + Send + 'static,
        Self::Item: Send + 'static,
    {
        assert!(buffer > 0, "buffer must be greater than zero");
        let (tx, rx) = tokio::sync::mpsc::channel(buffer);
        tokio::spawn(async move {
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
        crate::tokio_spawned::ReceiverStream::new(rx)
    }

    /// Apply an async function to each item in sequence, one at a time.
    ///
    /// See [`Then`].
    fn then<F, Fut>(self, func: F) -> Then<Self, F, Fut>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future,
    {
        Then {
            inner: self,
            func,
            curr: None,
            next: None,
        }
    }

    /// Apply an async function to each item, running up to `buffer` futures
    /// concurrently and preserving source order.
    ///
    /// See [`ThenBuffered`].
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn then_buffered<F, Fut>(self, buffer: usize, func: F) -> ThenBuffered<Self, F, Fut>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future,
    {
        assert!(buffer > 0, "buffer must be greater than zero");
        ThenBuffered {
            inner: self,
            func,
            curr: Default::default(),
            next: Default::default(),
            buffer,
        }
    }

    /// Apply an async function to each item, running up to `buffer` futures
    /// concurrently and yielding results in completion order.
    ///
    /// Unlike [`then_buffered`](Self::then_buffered), faster futures may
    /// overtake slower ones in the output.
    ///
    /// See [`ThenBufferedUnordered`].
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn then_buffered_unordered<F, Fut>(
        self,
        buffer: usize,
        func: F,
    ) -> ThenBufferedUnordered<Self, F, Fut>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future,
    {
        assert!(buffer > 0, "buffer must be greater than zero");
        ThenBufferedUnordered {
            inner: self,
            func,
            curr: Default::default(),
            next: Default::default(),
            buffer,
        }
    }

    /// Drive up to `buffer` of this pipeline's [`Future`] items concurrently,
    /// yielding their outputs in source order.
    ///
    /// The items must themselves be futures. This is the standalone
    /// buffered-concurrency combinator (the analogue of
    /// [`futures::StreamExt::buffered`](futures_util::StreamExt::buffered)); use
    /// [`then_buffered`](Self::then_buffered) to map items to futures and buffer
    /// in one step.
    ///
    /// See [`Buffered`].
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn buffered(self, buffer: usize) -> Buffered<Self>
    where
        Self::Item: Future,
    {
        self.then_buffered(
            buffer,
            core::convert::identity as fn(Self::Item) -> Self::Item,
        )
    }

    /// Drive up to `buffer` of this pipeline's [`Future`] items concurrently,
    /// yielding their outputs in completion order.
    ///
    /// Like [`buffered`](Self::buffered), but faster futures may overtake slower
    /// ones. See [`BufferedUnordered`].
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn buffered_unordered(self, buffer: usize) -> BufferedUnordered<Self>
    where
        Self::Item: Future,
    {
        self.then_buffered_unordered(
            buffer,
            core::convert::identity as fn(Self::Item) -> Self::Item,
        )
    }

    /// Flatten a pipeline of pipelines sequentially (one active inner pipeline
    /// at a time).
    ///
    /// See [`FlatMapBuffered`].
    fn flatten(self) -> Flatten<Self>
    where
        Self::Item: Pipeline,
    {
        FlatMapBuffered::new(self, std::convert::identity, 1)
    }

    /// Flatten a pipeline of pipelines, driving up to `buffer` inner pipelines
    /// concurrently.
    ///
    /// See [`FlatMapBuffered`].
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn flatten_buffered(self, buffer: usize) -> Flatten<Self>
    where
        Self::Item: Pipeline,
    {
        FlatMapBuffered::new(self, std::convert::identity, buffer)
    }

    /// Map each item to an inner [`Pipeline`] and run up to `buffer` of them
    /// concurrently, yielding all their items.
    ///
    /// See [`FlatMapBuffered`].
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn flat_map_buffered<F, P2>(self, buffer: usize, func: F) -> FlatMapBuffered<Self, F, P2>
    where
        F: FnMut(Self::Item) -> P2,
        P2: Pipeline,
    {
        FlatMapBuffered::new(self, func, buffer)
    }

    /// Map each item to an iterator and yield all resulting items in order.
    ///
    /// See [`FlatMap`].
    fn flat_map<IntoIt, F>(self, func: F) -> FlatMap<Self, F, IntoIt>
    where
        F: FnMut(Self::Item) -> IntoIt,
        IntoIt: IntoIterator,
    {
        FlatMap::new(self, func)
    }

    /// Transform each item with a sync function.
    ///
    /// See [`Map`].
    fn map<B, F>(self, func: F) -> Map<Self, F>
    where
        F: FnMut(Self::Item) -> B,
    {
        Map::new(self, func)
    }

    /// Keep only items for which the predicate returns `true`.
    ///
    /// See [`Filter`].
    fn filter<F>(self, func: F) -> Filter<Self, F>
    where
        F: FnMut(&Self::Item) -> bool,
    {
        Filter::new(self, func)
    }

    /// Keep only items for which an async predicate resolves to `true`.
    ///
    /// One predicate future runs at a time (source order preserved). The
    /// predicate receives `&Item`; the returned future may not borrow it (read
    /// synchronously and move what you need in). See [`FilterAsync`].
    fn filter_async<F, Fut>(self, func: F) -> FilterAsync<Self, F, Fut>
    where
        F: FnMut(&Self::Item) -> Fut,
        Fut: Future<Output = bool>,
    {
        FilterAsync::new(self, func)
    }

    /// Filter and transform items simultaneously with a sync function.
    ///
    /// Items for which `f` returns `None` are skipped.
    ///
    /// See [`FilterMap`].
    fn filter_map<B, F>(self, func: F) -> FilterMap<Self, F>
    where
        F: FnMut(Self::Item) -> Option<B>,
    {
        FilterMap::new(self, func)
    }

    /// Filter and transform items with an async function.
    ///
    /// The future resolves to `Option<B>`: `Some(b)` yields `b`, `None` drops the
    /// item. One future runs at a time (source order preserved). See
    /// [`FilterMapAsync`].
    fn filter_map_async<B, F, Fut>(self, func: F) -> FilterMapAsync<Self, F, Fut>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future<Output = Option<B>>,
    {
        FilterMapAsync::new(self, func)
    }

    /// Pair each item with its zero-based index.
    ///
    /// See [`Enumerate`].
    fn enumerate(self) -> Enumerate<Self> {
        Enumerate::new(self)
    }

    /// Call a function on each item for side effects, passing it through unchanged.
    ///
    /// See [`Inspect`].
    fn inspect<F>(self, func: F) -> Inspect<Self, F>
    where
        F: FnMut(&Self::Item),
    {
        Inspect::new(self, func)
    }

    /// Yield at most the first `n` items.
    ///
    /// See [`Take`].
    fn take(self, n: usize) -> Take<Self> {
        Take::new(self, n)
    }

    /// Skip the first `n` items.
    ///
    /// See [`Skip`].
    fn skip(self, n: usize) -> Skip<Self> {
        Skip::new(self, n)
    }

    /// Reduce all items into a single value using an accumulator function.
    ///
    /// See [`Fold`].
    fn fold<B, F>(self, init: B, func: F) -> Fold<Self, B, F>
    where
        F: FnMut(B, Self::Item) -> B,
    {
        Fold::new(self, init, func)
    }

    /// Count the number of items in the pipeline.
    fn count(self) -> impl Future<Output = usize> {
        self.fold(0usize, |n, _| n + 1)
    }

    /// Collect all items into a [`Vec`].
    fn collect(self) -> impl Future<Output = Vec<Self::Item>> {
        let cap = self.size_hint().0;
        self.fold(Vec::with_capacity(cap), |mut v, item| {
            v.push(item);
            v
        })
    }

    /// Call a function on each item for its side effects.
    fn for_each<F: FnMut(Self::Item)>(self, mut f: F) -> impl Future<Output = ()> {
        self.fold((), move |(), item| f(item))
    }

    /// Call an async function on each item, one at a time, waiting for each
    /// future to resolve before starting the next.
    ///
    /// Equivalent to `.then(f).drain()`.
    fn for_each_async<F, Fut>(self, f: F) -> impl Future<Output = ()>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future<Output = ()>,
    {
        self.then(f).drain()
    }

    /// Call an async function on each item, running up to `buffer` of them
    /// concurrently.
    ///
    /// Equivalent to `.then_buffered_unordered(buffer, f).drain()`.
    fn for_each_concurrent<F, Fut>(self, buffer: usize, f: F) -> impl Future<Output = ()>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future<Output = ()>,
    {
        self.then_buffered_unordered(buffer, f).drain()
    }

    /// Reduce all items into a single value using an async accumulator
    /// function, one item at a time.
    ///
    /// See [`FoldAsync`].
    fn fold_async<B, F, Fut>(self, init: B, func: F) -> FoldAsync<Self, B, F, Fut>
    where
        F: FnMut(B, Self::Item) -> Fut,
        Fut: Future<Output = B>,
    {
        FoldAsync::new(self, init, func)
    }

    /// Return `true` if any item satisfies the predicate; short-circuits on
    /// the first match.
    ///
    /// See [`Any`].
    fn any<F>(self, func: F) -> Any<Self, F>
    where
        F: FnMut(Self::Item) -> bool,
    {
        Any::new(self, func)
    }

    /// Return `true` if every item satisfies the predicate; short-circuits on
    /// the first non-match.
    ///
    /// See [`All`].
    fn all<F>(self, func: F) -> All<Self, F>
    where
        F: FnMut(Self::Item) -> bool,
    {
        All::new(self, func)
    }

    /// Return the first item satisfying the predicate, or `None`.
    ///
    /// Short-circuits on the first match.
    ///
    /// See [`Find`].
    fn find<F>(self, func: F) -> Find<Self, F>
    where
        F: FnMut(&Self::Item) -> bool,
    {
        Find::new(self, func)
    }

    /// Apply a function to each item and return the first `Some` result, or `None`.
    ///
    /// Short-circuits on the first `Some`.
    ///
    /// See [`FindMap`].
    fn find_map<B, F>(self, func: F) -> FindMap<Self, F>
    where
        F: FnMut(Self::Item) -> Option<B>,
    {
        FindMap::new(self, func)
    }

    /// Return the zero-based index of the first item satisfying the predicate,
    /// or `None`.
    ///
    /// Short-circuits on the first match.
    ///
    /// See [`Position`].
    fn position<F>(self, func: F) -> Position<Self, F>
    where
        F: FnMut(&Self::Item) -> bool,
    {
        Position::new(self, func)
    }

    /// Return the last item, or `None` if the pipeline is empty.
    fn last(self) -> impl Future<Output = Option<Self::Item>> {
        self.fold(None, |_, item| Some(item))
    }

    /// Return the item at zero-based position `n`, or `None` if the pipeline
    /// has fewer than `n + 1` items.
    ///
    /// Short-circuits after consuming `n + 1` items.
    ///
    /// See [`Nth`].
    fn nth(self, n: usize) -> Nth<Self> {
        Nth::new(self, n)
    }

    /// Split a pipeline of `(A, B)` pairs into `(Vec<A>, Vec<B>)`.
    fn unzip<A, B>(self) -> impl Future<Output = (Vec<A>, Vec<B>)>
    where
        Self: Pipeline<Item = (A, B)>,
    {
        // Both output vecs receive one item per pair, so the lower bound sizes
        // them exactly.
        let cap = self.size_hint().0;
        self.fold(
            (Vec::with_capacity(cap), Vec::with_capacity(cap)),
            |(mut va, mut vb), (a, b)| {
                va.push(a);
                vb.push(b);
                (va, vb)
            },
        )
    }

    /// Return the minimum item, or `None` if empty.
    ///
    /// If multiple items are equally minimum, the first is returned.
    fn min(self) -> impl Future<Output = Option<Self::Item>>
    where
        Self::Item: Ord,
    {
        self.fold(None, |acc: Option<Self::Item>, item| {
            Some(match acc {
                None => item,
                Some(a) => a.min(item),
            })
        })
    }

    /// Return the maximum item, or `None` if empty.
    ///
    /// If multiple items are equally maximum, the last is returned.
    fn max(self) -> impl Future<Output = Option<Self::Item>>
    where
        Self::Item: Ord,
    {
        self.fold(None, |acc: Option<Self::Item>, item| {
            Some(match acc {
                None => item,
                Some(a) => a.max(item),
            })
        })
    }

    /// Return the minimum item according to `compare`, or `None` if empty.
    ///
    /// If multiple items compare equal, the first is returned.
    fn min_by<F>(self, mut compare: F) -> impl Future<Output = Option<Self::Item>>
    where
        F: FnMut(&Self::Item, &Self::Item) -> Ordering,
    {
        self.fold(None, move |acc: Option<Self::Item>, item| {
            Some(match acc {
                None => item,
                Some(a) => match compare(&a, &item) {
                    Ordering::Greater => item,
                    _ => a,
                },
            })
        })
    }

    /// Return the maximum item according to `compare`, or `None` if empty.
    ///
    /// If multiple items compare equal, the last is returned.
    fn max_by<F>(self, mut compare: F) -> impl Future<Output = Option<Self::Item>>
    where
        F: FnMut(&Self::Item, &Self::Item) -> Ordering,
    {
        self.fold(None, move |acc: Option<Self::Item>, item| {
            Some(match acc {
                None => item,
                Some(a) => match compare(&a, &item) {
                    Ordering::Greater => a,
                    _ => item,
                },
            })
        })
    }

    /// Return the item with the smallest key, or `None` if empty.
    ///
    /// If multiple items have the same minimum key, the first is returned.
    fn min_by_key<B, F>(self, mut key: F) -> impl Future<Output = Option<Self::Item>>
    where
        B: Ord,
        F: FnMut(&Self::Item) -> B,
    {
        async move {
            self.fold(None::<(B, Self::Item)>, move |acc, item| {
                let k = key(&item);
                Some(match acc {
                    None => (k, item),
                    Some((ak, _)) if k < ak => (k, item),
                    Some(x) => x,
                })
            })
            .await
            .map(|(_, item)| item)
        }
    }

    /// Return the item with the largest key, or `None` if empty.
    ///
    /// If multiple items have the same maximum key, the last is returned.
    fn max_by_key<B, F>(self, mut key: F) -> impl Future<Output = Option<Self::Item>>
    where
        B: Ord,
        F: FnMut(&Self::Item) -> B,
    {
        async move {
            self.fold(None::<(B, Self::Item)>, move |acc, item| {
                let k = key(&item);
                Some(match acc {
                    None => (k, item),
                    Some((ak, _)) if k >= ak => (k, item),
                    Some(x) => x,
                })
            })
            .await
            .map(|(_, item)| item)
        }
    }

    /// Concatenate string-like items into a single `String`.
    fn concat(self) -> impl Future<Output = String>
    where
        Self::Item: AsRef<str>,
    {
        self.fold(String::new(), |mut s, item| {
            s.push_str(item.as_ref());
            s
        })
    }

    /// Split items into two `Vec`s based on a predicate.
    ///
    /// Items for which `func` returns `true` go into the first `Vec`; the
    /// rest go into the second.
    fn partition<F>(self, mut func: F) -> impl Future<Output = (Vec<Self::Item>, Vec<Self::Item>)>
    where
        F: FnMut(&Self::Item) -> bool,
    {
        self.fold((Vec::new(), Vec::new()), move |(mut yes, mut no), item| {
            if func(&item) {
                yes.push(item);
            } else {
                no.push(item);
            }
            (yes, no)
        })
    }

    /// Yield items while the predicate returns `true`, then terminate.
    ///
    /// The item that fails the predicate is consumed and dropped.
    ///
    /// See [`TakeWhile`].
    fn take_while<F>(self, func: F) -> TakeWhile<Self, F>
    where
        F: FnMut(&Self::Item) -> bool,
    {
        TakeWhile::new(self, func)
    }

    /// Yield items while an async predicate resolves to `true`, then terminate.
    ///
    /// The item that fails the predicate is consumed and dropped. One predicate
    /// future runs at a time (source order preserved). The predicate receives
    /// `&Item`; the returned future may not borrow it. See [`TakeWhileAsync`].
    fn take_while_async<F, Fut>(self, func: F) -> TakeWhileAsync<Self, F, Fut>
    where
        F: FnMut(&Self::Item) -> Fut,
        Fut: Future<Output = bool>,
    {
        TakeWhileAsync::new(self, func)
    }

    /// Skip items while the predicate returns `true`, then yield all remaining.
    ///
    /// See [`SkipWhile`].
    fn skip_while<F>(self, func: F) -> SkipWhile<Self, F>
    where
        F: FnMut(&Self::Item) -> bool,
    {
        SkipWhile::new(self, func)
    }

    /// Skip items while an async predicate resolves to `true`, then yield all
    /// remaining items.
    ///
    /// One predicate future runs at a time (source order preserved). The
    /// predicate receives `&Item`; the returned future may not borrow it. See
    /// [`SkipWhileAsync`].
    fn skip_while_async<F, Fut>(self, func: F) -> SkipWhileAsync<Self, F, Fut>
    where
        F: FnMut(&Self::Item) -> Fut,
        Fut: Future<Output = bool>,
    {
        SkipWhileAsync::new(self, func)
    }

    /// Thread mutable state through each item, yielding mapped results.
    ///
    /// Terminates early if the function returns `None`.
    ///
    /// See [`Scan`].
    fn scan<St, B, F>(self, state: St, func: F) -> Scan<Self, St, F>
    where
        F: FnMut(&mut St, Self::Item) -> Option<B>,
    {
        Scan::new(self, state, func)
    }

    /// Thread mutable state through each item, yielding the mapped result of an
    /// async function.
    ///
    /// Terminates early if the future resolves to `None`. One future runs at a
    /// time (source order preserved). The state is passed as `&mut St`
    /// synchronously; the returned future may not borrow it. See [`ScanAsync`].
    fn scan_async<St, B, F, Fut>(self, state: St, func: F) -> ScanAsync<Self, St, F, Fut>
    where
        F: FnMut(&mut St, Self::Item) -> Fut,
        Fut: Future<Output = Option<B>>,
    {
        ScanAsync::new(self, state, func)
    }

    /// Cache exhaustion so that once `poll` returns `Ready(())`, subsequent
    /// polls return `Ready(())` immediately.
    ///
    /// See [`Fuse`].
    fn fuse(self) -> Fuse<Self> {
        Fuse::new(self)
    }

    /// Yield all items from `self`, then all items from `second`.
    ///
    /// See [`Chain`].
    fn chain<P2>(self, second: P2) -> Chain<Self, P2>
    where
        P2: Pipeline<Item = Self::Item>,
    {
        Chain::new(self, second)
    }

    /// Pair items from `self` with items from `second` into tuples.
    ///
    /// Both inner pipelines are driven concurrently. Stops when either is
    /// exhausted.
    ///
    /// See [`Zip`].
    fn zip<P2>(self, second: P2) -> Zip<Self, P2>
    where
        P2: Pipeline,
    {
        Zip::new(self, second)
    }

    /// Interleave this pipeline with another of the same item type, yielding
    /// items from whichever side is ready.
    ///
    /// Both sides are driven concurrently; the result is exhausted only once
    /// both are. Items arrive in no particular order. See [`Merge`] (and
    /// [`merge_all`](crate::merge_all) for many pipelines at once).
    fn merge<P2>(self, other: P2) -> Merge<Self, P2>
    where
        P2: Pipeline<Item = Self::Item>,
    {
        Merge::new(self, other)
    }

    /// Yield items until `signal` resolves, then terminate.
    ///
    /// See [`TakeUntil`].
    fn take_until<Fut>(self, signal: Fut) -> TakeUntil<Self, Fut>
    where
        Fut: Future,
    {
        TakeUntil::new(self, signal)
    }

    /// Buffer one item ahead so the next item can be inspected without
    /// consuming it.
    ///
    /// See [`Peekable`].
    fn peekable(self) -> Peekable<Self> {
        Peekable::new(self)
    }

    /// Group items into chunks of at most `size` items.
    ///
    /// The last chunk may be smaller if the source is exhausted before a full
    /// chunk is assembled.
    ///
    /// See [`Chunks`].
    fn chunks(self, size: usize) -> Chunks<Self> {
        Chunks::new(self, size)
    }
}

impl<P: Pipeline> PipelineExt for P {}
