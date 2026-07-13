use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that skips `Ok` items while a sync predicate returns `true`,
/// then yields all remaining items. `Err` items pass through unchanged.
///
/// The first `Ok` item for which the predicate returns `false` is yielded, along
/// with every item after it. `Err` items are error-transparent — they pass
/// through in both the skipping and the yielding phase and do not affect the
/// boundary.
///
/// Returned by [`TryPipelineExt::try_skip_while`](crate::TryPipelineExt::try_skip_while).
#[pin_project]
#[derive(Clone)]
pub struct TrySkipWhile<P, F> {
    #[pin]
    inner: P,
    func: F,
    skipping: bool,
}

impl<P, F> TrySkipWhile<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        TrySkipWhile {
            inner,
            func,
            skipping: true,
        }
    }
}

impl<P, T, E, F> Pipeline for TrySkipWhile<P, F>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(&T) -> bool,
{
    type Item = Result<T, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let mut this = self.project();
        loop {
            match this.inner.as_mut().next(cx)? {
                // Error-transparent in both phases.
                Err(e) => return Some(Err(e)),
                Ok(v) => {
                    if *this.skipping && (this.func)(&v) {
                        continue;
                    }
                    *this.skipping = false;
                    return Some(Ok(v));
                }
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let (lo, hi) = self.inner.size_hint();
        if self.skipping {
            // An unknown Ok prefix may still be skipped.
            (0, hi)
        } else {
            (lo, hi)
        }
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for TrySkipWhile<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrySkipWhile")
            .field("inner", &self.inner)
            .field("skipping", &self.skipping)
            .finish_non_exhaustive()
    }
}
