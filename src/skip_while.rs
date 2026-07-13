use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that skips items while the predicate returns `true`,
/// then yields all remaining items.
///
/// Returned by [`PipelineExt::skip_while`](crate::PipelineExt::skip_while).
#[pin_project]
#[derive(Clone)]
pub struct SkipWhile<P, F> {
    #[pin]
    inner: P,
    func: F,
    skipping: bool,
}

impl<P, F> SkipWhile<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        SkipWhile {
            inner,
            func,
            skipping: true,
        }
    }
}

impl<P: Pipeline, F: FnMut(&P::Item) -> bool> Pipeline for SkipWhile<P, F> {
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P::Item> {
        let mut this = self.project();
        loop {
            let item = this.inner.as_mut().next(cx)?;
            if *this.skipping && (this.func)(&item) {
                continue;
            }
            *this.skipping = false;
            return Some(item);
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lo, hi) = self.inner.size_hint();
        if self.skipping {
            // An unknown prefix may still be skipped.
            (0, hi)
        } else {
            // Done skipping; every remaining item passes through.
            (lo, hi)
        }
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for SkipWhile<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SkipWhile")
            .field("inner", &self.inner)
            .field("skipping", &self.skipping)
            .finish_non_exhaustive()
    }
}
