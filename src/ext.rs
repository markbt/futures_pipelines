use crate::drain::Drain;
use crate::enumerate::Enumerate;
use crate::filter::Filter;
use crate::filter_map::FilterMap;
use crate::inspect::Inspect;
use crate::map::Map;
use crate::skip::Skip;
use crate::take::Take;
use crate::then::Then;
use crate::then_buffered::ThenBuffered;
use crate::Pipeline;
use std::future::Future;

/// Extension methods for all [`Pipeline`] implementors.
pub trait PipelineExt: Pipeline + Sized {
    /// Consume all items, returning a [`Future`] that resolves when the
    /// pipeline is exhausted.
    fn drain(self) -> Drain<Self> {
        Drain::new(self)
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
    fn then_buffered<F, Fut>(self, buffer: usize, func: F) -> ThenBuffered<Self, F, Fut>
    where
        F: FnMut(Self::Item) -> Fut,
        Fut: Future,
    {
        ThenBuffered {
            inner: self,
            func,
            curr: Default::default(),
            next: Default::default(),
            buffer,
        }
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
}

impl<P: Pipeline> PipelineExt for P {}
