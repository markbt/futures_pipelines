use pin_project::pin_project;
use std::future::Future;
use std::iter::IntoIterator;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

pub trait Pipeline {
    type Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()>;

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item>;
}

#[pin_project]
pub struct Iter<I: Iterator>(Option<I>);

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
}

#[pin_project]
pub struct Drain<P: Pipeline>(#[pin] P);

impl<P: Pipeline> Future for Drain<P> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let inner_poll = this.0.as_mut().poll(cx);
        while let Some(item) = this.0.as_mut().next(cx) {
            drop(item);
        }
        inner_poll
    }
}

pub trait PipelineExt: Pipeline + Sized {
    fn drain(self) -> Drain<Self> {
        Drain(self)
    }
}

impl<P: Pipeline> PipelineExt for P {
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::pin_mut;

    #[tokio::test]
    async fn test_iter() {
        let i = iter(vec![1, 2, 3]).drain();
        pin_mut!(i);
        i.await;
    }
}
