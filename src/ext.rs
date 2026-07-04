use crate::drain::Drain;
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
}

impl<P: Pipeline> PipelineExt for P {}
