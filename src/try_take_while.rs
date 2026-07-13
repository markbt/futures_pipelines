use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that yields items while a sync predicate returns `true` for
/// the `Ok` values, then terminates. `Err` items pass through unchanged.
///
/// The `Ok` item that fails the predicate is consumed and dropped. `Err` items
/// are error-transparent — they pass through and do not affect the boundary.
///
/// Returned by [`TryPipelineExt::try_take_while`](crate::TryPipelineExt::try_take_while).
#[pin_project]
#[derive(Clone)]
pub struct TryTakeWhile<P, F> {
    #[pin]
    inner: P,
    func: F,
    done: bool,
}

impl<P, F> TryTakeWhile<P, F> {
    pub(crate) fn new(inner: P, func: F) -> Self {
        TryTakeWhile {
            inner,
            func,
            done: false,
        }
    }
}

impl<P, T, E, F> Pipeline for TryTakeWhile<P, F>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(&T) -> bool,
{
    type Item = Result<T, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        if *this.done {
            return Poll::Ready(());
        }
        this.inner.poll(cx)
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        if *this.done {
            return None;
        }
        match this.inner.next(cx)? {
            Ok(v) => {
                if (this.func)(&v) {
                    Some(Ok(v))
                } else {
                    *this.done = true;
                    cx.waker().wake_by_ref();
                    None
                }
            }
            // Error-transparent: pass the Err straight through.
            Err(e) => Some(Err(e)),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            (0, Some(0))
        } else {
            // May stop at any Ok item, so the lower bound collapses to 0.
            (0, self.inner.size_hint().1)
        }
    }
}

impl<P: std::fmt::Debug, F> std::fmt::Debug for TryTakeWhile<P, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryTakeWhile")
            .field("inner", &self.inner)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}
