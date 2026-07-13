use crate::and_then::AndThen;
use crate::and_then_buffered::{AndThenBuffered, TryBuffered};
use crate::and_then_buffered_unordered::{AndThenBufferedUnordered, TryBufferedUnordered};
use crate::err_into::ErrInto;
use crate::inspect_err::InspectErr;
use crate::inspect_ok::InspectOk;
use crate::map_err::MapErr;
use crate::map_ok::MapOk;
use crate::or_else::OrElse;
use crate::try_filter::TryFilter;
use crate::try_filter_async::TryFilterAsync;
use crate::try_filter_map::TryFilterMap;
use crate::try_filter_map_async::TryFilterMapAsync;
use crate::try_flatten::TryFlatten;
use crate::try_fold::TryFold;
use crate::try_fold_async::TryFoldAsync;
use crate::try_next::TryNext;
use crate::try_skip_while::TrySkipWhile;
use crate::try_skip_while_async::TrySkipWhileAsync;
use crate::try_take_while::TryTakeWhile;
use crate::try_take_while_async::TryTakeWhileAsync;
use crate::{iter, Either, Iter, Pipeline, PipelineExt, TryPipeline};
use std::future::Future;
use std::iter::Once;

/// The per-item mapping used by [`TryPipelineExt::try_flatten_buffered`]: an
/// `Ok(inner)` becomes the inner pipeline; an `Err(e)` becomes a one-item
/// pipeline yielding that error, so it keeps its place among the flattened items.
/// Both arms share `Item = Result<U, E>`, so the [`Either`] is a `Pipeline`.
fn try_flatten_arm<Inner, U, E>(item: Result<Inner, E>) -> Either<Inner, Iter<Once<Result<U, E>>>>
where
    Inner: Pipeline<Item = Result<U, E>>,
{
    match item {
        Ok(inner) => Either::Left(inner),
        Err(e) => Either::Right(iter(std::iter::once(Err(e)))),
    }
}

/// Extension methods for every [`TryPipeline`] — pipelines whose items are
/// `Result`s.
///
/// Mirrors [`futures::TryStreamExt`](futures_util::TryStreamExt). The adaptors
/// are **error-transparent** (they pass `Err` items through unchanged and never
/// cancel sibling in-flight futures); only the terminals short-circuit on the
/// first `Err`. Import this alongside
/// [`PipelineExt`] — the method names don't collide, so a
/// chain can freely mix `map`/`filter` with `map_ok`/`and_then`.
pub trait TryPipelineExt: TryPipeline + Sized {
    /// Apply a sync function to the `Ok` value of each item, passing `Err` items
    /// through unchanged.
    ///
    /// See [`MapOk`].
    fn map_ok<U, F>(self, func: F) -> MapOk<Self, F>
    where
        F: FnMut(Self::Ok) -> U,
    {
        MapOk::new(self, func)
    }

    /// Apply a sync function to the `Err` value of each item, passing `Ok` items
    /// through unchanged.
    ///
    /// See [`MapErr`].
    fn map_err<E2, F>(self, func: F) -> MapErr<Self, F>
    where
        F: FnMut(Self::Error) -> E2,
    {
        MapErr::new(self, func)
    }

    /// Convert the `Err` value of each item into another error type via
    /// [`Into`], passing `Ok` items through unchanged.
    ///
    /// See [`ErrInto`].
    fn err_into<E2>(self) -> ErrInto<Self, E2>
    where
        Self::Error: Into<E2>,
    {
        ErrInto::new(self)
    }

    /// Call a function on the `Ok` value of each item for side effects, passing
    /// every item through unchanged.
    ///
    /// See [`InspectOk`].
    fn inspect_ok<F>(self, func: F) -> InspectOk<Self, F>
    where
        F: FnMut(&Self::Ok),
    {
        InspectOk::new(self, func)
    }

    /// Call a function on the `Err` value of each item for side effects, passing
    /// every item through unchanged.
    ///
    /// See [`InspectErr`].
    fn inspect_err<F>(self, func: F) -> InspectErr<Self, F>
    where
        F: FnMut(&Self::Error),
    {
        InspectErr::new(self, func)
    }

    /// Keep only `Ok` items matching a sync predicate, passing every `Err` item
    /// through unchanged.
    ///
    /// See [`TryFilter`].
    fn try_filter<F>(self, func: F) -> TryFilter<Self, F>
    where
        F: FnMut(&Self::Ok) -> bool,
    {
        TryFilter::new(self, func)
    }

    /// Filter and transform `Ok` items with a fallible sync function, passing
    /// every `Err` item through unchanged.
    ///
    /// The function returns `Result<Option<U>, Error>`: `Ok(None)` drops the
    /// item, `Ok(Some(u))` yields `Ok(u)`, and `Err(e)` yields `Err(e)`.
    ///
    /// See [`TryFilterMap`].
    fn try_filter_map<U, F>(self, func: F) -> TryFilterMap<Self, F>
    where
        F: FnMut(Self::Ok) -> Result<Option<U>, Self::Error>,
    {
        TryFilterMap::new(self, func)
    }

    /// Keep only `Ok` items for which an async predicate resolves to `true`,
    /// passing every `Err` item through unchanged.
    ///
    /// One predicate future runs at a time (source order preserved). The
    /// predicate receives `&Ok`; the returned future may not borrow it (read
    /// synchronously and move what you need in). See [`TryFilterAsync`].
    fn try_filter_async<F, Fut>(self, func: F) -> TryFilterAsync<Self, F, Fut>
    where
        F: FnMut(&Self::Ok) -> Fut,
        Fut: Future<Output = bool>,
    {
        TryFilterAsync::new(self, func)
    }

    /// Filter and transform `Ok` items with a fallible async function, passing
    /// every `Err` item through unchanged.
    ///
    /// The future resolves to `Result<Option<U>, Error>`: `Ok(None)` drops the
    /// item, `Ok(Some(u))` yields `Ok(u)`, and `Err(e)` yields `Err(e)`. One
    /// future runs at a time (source order preserved). See [`TryFilterMapAsync`].
    fn try_filter_map_async<U, F, Fut>(self, func: F) -> TryFilterMapAsync<Self, F, Fut>
    where
        F: FnMut(Self::Ok) -> Fut,
        Fut: Future<Output = Result<Option<U>, Self::Error>>,
    {
        TryFilterMapAsync::new(self, func)
    }

    /// Yield items while a sync predicate returns `true` for the `Ok` values,
    /// then terminate. `Err` items pass through unchanged.
    ///
    /// See [`TryTakeWhile`].
    fn try_take_while<F>(self, func: F) -> TryTakeWhile<Self, F>
    where
        F: FnMut(&Self::Ok) -> bool,
    {
        TryTakeWhile::new(self, func)
    }

    /// Skip `Ok` items while a sync predicate returns `true`, then yield the rest.
    /// `Err` items pass through unchanged.
    ///
    /// See [`TrySkipWhile`].
    fn try_skip_while<F>(self, func: F) -> TrySkipWhile<Self, F>
    where
        F: FnMut(&Self::Ok) -> bool,
    {
        TrySkipWhile::new(self, func)
    }

    /// Yield items while a fallible async predicate resolves to `Ok(true)` for
    /// the `Ok` values, then terminate. `Err` items pass through unchanged; a
    /// predicate error is yielded and terminates.
    ///
    /// See [`TryTakeWhileAsync`].
    fn try_take_while_async<F, Fut>(self, func: F) -> TryTakeWhileAsync<Self, F, Fut>
    where
        F: FnMut(&Self::Ok) -> Fut,
        Fut: Future<Output = Result<bool, Self::Error>>,
    {
        TryTakeWhileAsync::new(self, func)
    }

    /// Skip `Ok` items while a fallible async predicate resolves to `Ok(true)`,
    /// then yield the rest. `Err` items pass through unchanged; a predicate error
    /// is yielded and stops skipping.
    ///
    /// See [`TrySkipWhileAsync`].
    fn try_skip_while_async<F, Fut>(self, func: F) -> TrySkipWhileAsync<Self, F, Fut>
    where
        F: FnMut(&Self::Ok) -> Fut,
        Fut: Future<Output = Result<bool, Self::Error>>,
    {
        TrySkipWhileAsync::new(self, func)
    }

    /// Drive up to `buffer` of this pipeline's already-fallible `Ok` futures
    /// concurrently, in source order, passing `Err` items through unchanged.
    ///
    /// The `Ok` values must themselves be futures resolving to `Result`. See
    /// [`TryBuffered`].
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn try_buffered<U>(self, buffer: usize) -> TryBuffered<Self>
    where
        Self::Ok: Future<Output = Result<U, Self::Error>>,
    {
        self.and_then_buffered(buffer, core::convert::identity as fn(Self::Ok) -> Self::Ok)
    }

    /// Drive up to `buffer` of this pipeline's already-fallible `Ok` futures
    /// concurrently, in completion order, passing `Err` items through unchanged.
    ///
    /// See [`TryBufferedUnordered`].
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn try_buffered_unordered<U>(self, buffer: usize) -> TryBufferedUnordered<Self>
    where
        Self::Ok: Future<Output = Result<U, Self::Error>>,
    {
        self.and_then_buffered_unordered(
            buffer,
            core::convert::identity as fn(Self::Ok) -> Self::Ok,
        )
    }

    /// Concatenate the `Ok` string-like values into a single `String`,
    /// short-circuiting and returning `Err` on the first error.
    fn try_concat(self) -> impl Future<Output = Result<String, Self::Error>>
    where
        Self::Ok: AsRef<str>,
    {
        self.try_fold(String::new(), |mut s, item| {
            s.push_str(item.as_ref());
            Ok(s)
        })
    }

    /// Fold the `Ok` values into an accumulator, short-circuiting on the first
    /// error (from the pipeline or the accumulator function).
    ///
    /// See [`TryFold`].
    fn try_fold<B, F>(self, init: B, func: F) -> TryFold<Self, B, F>
    where
        F: FnMut(B, Self::Ok) -> Result<B, Self::Error>,
    {
        TryFold::new(self, init, func)
    }

    /// Apply a fallible sync function to each `Ok` value for its side effects,
    /// short-circuiting on the first error (from the pipeline or the function).
    ///
    /// Resolves to `Ok(())` if the pipeline is exhausted without error.
    fn try_for_each<F>(self, mut func: F) -> impl Future<Output = Result<(), Self::Error>>
    where
        F: FnMut(Self::Ok) -> Result<(), Self::Error>,
    {
        self.try_fold((), move |(), item| func(item))
    }

    /// Collect the `Ok` values into any [`Default`] + [`Extend`] collection
    /// (e.g. a [`Vec`]), short-circuiting and returning `Err` on the first
    /// error. The collection type is usually inferred; annotate it
    /// (`.try_collect::<Vec<_>>()`) when it is not.
    fn try_collect<C: Default + Extend<Self::Ok>>(
        self,
    ) -> impl Future<Output = Result<C, Self::Error>> {
        self.try_fold(C::default(), |mut c, item| {
            c.extend(std::iter::once(item));
            Ok(c)
        })
    }

    /// Apply an async function to the `Ok` value of each item sequentially,
    /// passing `Err` items through unchanged and preserving source order.
    ///
    /// Error-transparent: an `Err` produced by the function is delivered like any
    /// other item, not short-circuited. See [`AndThen`].
    fn and_then<U, F, Fut>(self, func: F) -> AndThen<Self, F, Fut>
    where
        F: FnMut(Self::Ok) -> Fut,
        Fut: Future<Output = Result<U, Self::Error>>,
    {
        AndThen::new(self, func)
    }

    /// Apply an async recovery function to the `Err` value of each item
    /// sequentially, passing `Ok` items through unchanged.
    ///
    /// See [`OrElse`].
    fn or_else<E2, F, Fut>(self, func: F) -> OrElse<Self, F, Fut>
    where
        F: FnMut(Self::Error) -> Fut,
        Fut: Future<Output = Result<Self::Ok, E2>>,
    {
        OrElse::new(self, func)
    }

    /// Apply an async function to the `Ok` value of up to `buffer` items
    /// concurrently, preserving source order and passing `Err` items through
    /// unchanged.
    ///
    /// See [`AndThenBuffered`].
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn and_then_buffered<U, F, Fut>(self, buffer: usize, func: F) -> AndThenBuffered<Self, F, Fut>
    where
        F: FnMut(Self::Ok) -> Fut,
        Fut: Future<Output = Result<U, Self::Error>>,
    {
        assert!(buffer > 0, "buffer must be greater than zero");
        AndThenBuffered::new(self, func, buffer)
    }

    /// Apply an async function to the `Ok` value of up to `buffer` items
    /// concurrently, yielding results in completion order and passing `Err`
    /// items through unchanged.
    ///
    /// See [`AndThenBufferedUnordered`].
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn and_then_buffered_unordered<U, F, Fut>(
        self,
        buffer: usize,
        func: F,
    ) -> AndThenBufferedUnordered<Self, F, Fut>
    where
        F: FnMut(Self::Ok) -> Fut,
        Fut: Future<Output = Result<U, Self::Error>>,
    {
        assert!(buffer > 0, "buffer must be greater than zero");
        AndThenBufferedUnordered::new(self, func, buffer)
    }

    /// Apply an async function to each `Ok` value, running up to `buffer` of them
    /// concurrently, and short-circuit on the first error (from the pipeline or
    /// any of the futures).
    ///
    /// On the first error the remaining in-flight futures are dropped
    /// (cancelled). Because errors surface in completion order, the returned
    /// error is the first one to *occur*, not the first in source order.
    /// Resolves to `Ok(())` if the pipeline is exhausted without error.
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn try_for_each_concurrent<F, Fut>(
        self,
        buffer: usize,
        func: F,
    ) -> impl Future<Output = Result<(), Self::Error>>
    where
        F: FnMut(Self::Ok) -> Fut,
        Fut: Future<Output = Result<(), Self::Error>>,
    {
        self.and_then_buffered_unordered(buffer, func)
            .try_for_each(|()| Ok(()))
    }

    /// Fold the `Ok` values into an accumulator using an async accumulator
    /// function, short-circuiting on the first error (from the pipeline or an
    /// accumulator future).
    ///
    /// See [`TryFoldAsync`].
    fn try_fold_async<B, F, Fut>(self, init: B, func: F) -> TryFoldAsync<Self, B, F, Fut>
    where
        F: FnMut(B, Self::Ok) -> Fut,
        Fut: Future<Output = Result<B, Self::Error>>,
    {
        TryFoldAsync::new(self, init, func)
    }

    /// Resolve to the pipeline's next item: `Ok(Some(v))` for the next `Ok`,
    /// `Err(e)` for the next `Err`, or `Ok(None)` when exhausted.
    ///
    /// Requires the pipeline to be [`Unpin`]; `boxed` a non-`Unpin` pipeline
    /// first. See [`TryNext`].
    fn try_next(&mut self) -> TryNext<'_, Self>
    where
        Self: Unpin,
    {
        TryNext::new(self)
    }

    /// Flatten a fallible pipeline whose `Ok` value is itself a fallible pipeline
    /// (with the same error type), sequentially.
    ///
    /// `Ok(inner)` pipelines are drained in turn; an outer `Err` is yielded in
    /// its source position. Error-transparent — see [`TryFlatten`].
    fn try_flatten(self) -> TryFlatten<Self, Self::Ok>
    where
        Self::Ok: TryPipeline<Error = Self::Error>,
    {
        TryFlatten::new(self)
    }

    /// Flatten a fallible pipeline of fallible pipelines, driving up to `buffer`
    /// inner pipelines concurrently (unordered).
    ///
    /// Like [`try_flatten`](Self::try_flatten) but concurrent; an outer `Err` is
    /// still surfaced. Built by mapping each item to an inner pipeline (an `Err`
    /// becomes a one-item pipeline) and reusing
    /// [`flatten_buffered`](crate::PipelineExt::flatten_buffered).
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is zero.
    fn try_flatten_buffered(
        self,
        buffer: usize,
    ) -> impl Pipeline<Item = Result<<Self::Ok as TryPipeline>::Ok, Self::Error>>
    where
        Self::Ok: TryPipeline<Error = Self::Error>,
    {
        self.map(try_flatten_arm::<Self::Ok, <Self::Ok as TryPipeline>::Ok, Self::Error>)
            .flatten_buffered(buffer)
    }
}

impl<P: TryPipeline> TryPipelineExt for P {}
