use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Pipeline adaptor that maps each item to an iterator and yields all items
/// from each inner iterator in order before moving to the next source item.
///
/// The inner iterators are sync (`IntoIterator`). For async inner pipelines
/// see `flatten_buffered` (Session 10).
///
/// Returned by [`PipelineExt::flat_map`](crate::ext::PipelineExt::flat_map).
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
        // Don't signal Ready while a non-empty inner iter may remain.
        if this.iter.is_some() && inner_poll.is_ready() {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        inner_poll
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let mut this = self.project();
        loop {
            // Drain the current inner iterator if one is active.
            if let Some(item) = this.iter.as_mut().and_then(|it| it.next()) {
                return Some(item);
            }
            // Current iter exhausted (or not yet started); get the next source item.
            *this.iter = None;
            let source = this.inner.as_mut().next(cx)?;
            *this.iter = Some((this.func)(source).into_iter());
        }
    }
}
