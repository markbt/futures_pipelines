use futures::ready;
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

#[pin_project]
pub struct Then<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    next: Option<Fut::Output>,
}

impl<P, F, Fut> Pipeline for Then<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    type Item = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let next = ready!(curr.poll(cx));
                this.curr.set(None);
                *this.next = Some(next);
                return Poll::Pending;
            } else if this.next.is_none() {
                if let Some(item) = this.inner.as_mut().next(cx) {
                    let fut = (this.func)(item);
                    this.curr.set(Some(fut));
                } else {
                    return inner_poll;
                }
            } else {
                return Poll::Pending;
            }
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let next = this.next.take();
        if next.is_some() {
            cx.waker().wake_by_ref();
        }
        next
    }
}

pub trait PipelineExt: Pipeline + Sized {
    fn drain(self) -> Drain<Self> {
        Drain(self)
    }

    fn then<F, Fut>(self, func: F) -> Then<Self, F, Fut>
    where
        F: Fn(Self::Item) -> Fut,
        Fut: Future,
    {
        Then {
            inner: self,
            func,
            curr: None,
            next: None,
        }
    }
}

impl<P: Pipeline> PipelineExt for P {}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::pin_mut;

    #[tokio::test]
    async fn test_iter() {
        let i = iter(vec![1, 2, 3])
            .then(|v| async move {
                println!("V: {v}");
                v
            })
            .drain();
        pin_mut!(i);
        i.await;
    }
}
