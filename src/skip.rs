use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that skips the first `n` items.
///
/// Skipped items are consumed and dropped immediately in `next()` without
/// requiring an extra poll cycle per skipped item.
///
/// Returned by [`PipelineExt::skip`](crate::PipelineExt::skip).
#[pin_project]
#[derive(Clone)]
pub struct Skip<P> {
    #[pin]
    inner: P,
    remaining: usize,
}

impl<P> Skip<P> {
    pub(crate) fn new(inner: P, n: usize) -> Self {
        Skip {
            inner,
            remaining: n,
        }
    }
}

impl<P: Pipeline> Pipeline for Skip<P> {
    type Item = P::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<P::Item> {
        let mut this = self.project();
        loop {
            let item = this.inner.as_mut().next(cx)?;
            if *this.remaining > 0 {
                *this.remaining -= 1;
            } else {
                return Some(item);
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lo, hi) = self.inner.size_hint();
        (
            lo.saturating_sub(self.remaining),
            hi.map(|h| h.saturating_sub(self.remaining)),
        )
    }
}

impl<P: std::fmt::Debug> std::fmt::Debug for Skip<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Skip")
            .field("inner", &self.inner)
            .field("remaining", &self.remaining)
            .finish_non_exhaustive()
    }
}
