use crate::Pipeline;
use pin_project::pin_project;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A pipeline that yields items from a synchronous iterator.
///
/// Created by [`iter`].
#[pin_project]
#[derive(Clone, Debug)]
pub struct Iter<I: Iterator>(Option<I>);

/// Create a pipeline from any value that implements [`IntoIterator`].
///
/// Items are produced synchronously; this is the typical source stage of a
/// pipeline chain.
pub fn iter<II: IntoIterator>(iter: II) -> Iter<II::IntoIter> {
    Iter(Some(iter.into_iter()))
}

impl<I: Iterator> Pipeline for Iter<I> {
    type Item = I::Item;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        match this.0 {
            Some(_) => Poll::Pending,
            None => Poll::Ready(()),
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        if let Some(iter) = this.0 {
            match iter.next() {
                Some(item) => return Some(item),
                None => {
                    *this.0 = None;
                    cx.waker().wake_by_ref();
                }
            }
        }
        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            Some(iter) => iter.size_hint(),
            None => (0, Some(0)),
        }
    }
}
