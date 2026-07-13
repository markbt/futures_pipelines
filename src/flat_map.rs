use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that maps each item to an iterator and yields all items
/// from each inner iterator in order before moving to the next source item.
///
/// The inner iterators are sync (`IntoIterator`). For async inner pipelines
/// see [`flat_map_buffered`](crate::PipelineExt::flat_map_buffered).
///
/// Returned by [`PipelineExt::flat_map`](crate::PipelineExt::flat_map).
#[pin_project]
pub struct FlatMap<P, F, IntoIt>
where
    IntoIt: IntoIterator,
{
    #[pin]
    inner: P,
    func: F,
    iter: Option<IntoIt::IntoIter>,
}

impl<P, F, IntoIt> FlatMap<P, F, IntoIt>
where
    IntoIt: IntoIterator,
{
    pub(crate) fn new(inner: P, func: F) -> Self {
        FlatMap {
            inner,
            func,
            iter: None,
        }
    }
}

impl<P, F, IntoIt> Pipeline for FlatMap<P, F, IntoIt>
where
    P: Pipeline,
    F: FnMut(P::Item) -> IntoIt,
    IntoIt: IntoIterator,
{
    type Item = IntoIt::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);
        // Don't signal Ready while a non-empty inner iter may remain. Don't
        // wake_by_ref() here though: waking belongs to next() (only when it
        // actually returns Some). A downstream sequential stage may leave
        // the remaining items undrained for a while by design — waking
        // unconditionally here would busy-loop forever waiting for that
        // drain, starving paused-time clocks of any advancement.
        if this.iter.is_some() && inner_poll.is_ready() {
            return Poll::Pending;
        }
        inner_poll
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let mut this = self.project();
        loop {
            // Drain the current inner iterator if one is active.
            if let Some(item) = this.iter.as_mut().and_then(|it| it.next()) {
                cx.waker().wake_by_ref();
                return Some(item);
            }
            if this.iter.is_some() {
                // The current inner iterator just became empty. poll()'s
                // "iter.is_some() && inner ready" check depends on this
                // transition to know when it can finally report Ready, so
                // wake even though this call might not have a new item to
                // hand back yet (e.g. if the source is also exhausted).
                *this.iter = None;
                cx.waker().wake_by_ref();
            }
            let source = this.inner.as_mut().next(cx)?;
            *this.iter = Some((this.func)(source).into_iter());
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Each source item expands to an unknown number of items; only the
        // currently-active inner iterator provides a lower bound.
        let lo = self.iter.as_ref().map_or(0, |it| it.size_hint().0);
        (lo, None)
    }
}

impl<P, F, IntoIt> std::fmt::Debug for FlatMap<P, F, IntoIt>
where
    P: std::fmt::Debug,
    IntoIt: IntoIterator,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlatMap")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<P, F, IntoIt> Clone for FlatMap<P, F, IntoIt>
where
    P: Clone,
    F: Clone,
    IntoIt: IntoIterator,
    IntoIt::IntoIter: Clone,
{
    fn clone(&self) -> Self {
        FlatMap {
            inner: self.inner.clone(),
            func: self.func.clone(),
            iter: self.iter.clone(),
        }
    }
}
