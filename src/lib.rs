use futures::ready;
use futures::Stream;
use pin_project::pin_project;
use std::collections::VecDeque;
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

#[pin_project]
pub struct ThenBuffered<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: futures::stream::FuturesOrdered<Fut>,
    next: VecDeque<Fut::Output>,
    buffer: usize,
}

impl<P, F, Fut> Pipeline for ThenBuffered<P, F, Fut>
where
    P: Pipeline,
    F: FnMut(P::Item) -> Fut,
    Fut: Future,
{
    type Item = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        let inner_poll = this.inner.as_mut().poll(cx);

        while this.next.len() + this.curr.len() < *this.buffer {
            if let Some(item) = this.inner.as_mut().next(cx) {
                let fut = (this.func)(item);
                this.curr.as_mut().push_back(fut);
            } else {
                break;
            }
        }
        while let Some(next) = ready!(this.curr.as_mut().poll_next(cx)) {
            this.next.push_back(next);
        }
        if this.next.len() > 0 {
            return Poll::Pending;
        } else {
            return inner_poll;
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        let next = this.next.pop_front();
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

    fn then_buffered<F, Fut>(self, buffer: usize, func: F) -> ThenBuffered<Self, F, Fut>
    where
        F: Fn(Self::Item) -> Fut,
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use std::time::Instant;

    #[tokio::test]
    async fn test_iter() {
        let i = iter(vec![1, 2, 3, 4, 5, 6, 7, 8])
            .then_buffered(3, |v| async move {
                println!("A start: {v}");
                let start = Instant::now();
                let dur = Duration::from_millis(20 * v);
                tokio::time::sleep(dur).await;
                println!("A finish: {v} {:?} late", start.elapsed() - dur);
                v
            })
            .then(|v| async move {
                println!("B start: {v}");
                let start = Instant::now();
                let dur = Duration::from_millis(100 * v);
                tokio::time::sleep(dur).await;
                println!("B finish: {v} {:?} late", start.elapsed() - dur);
                v
            })
            .drain();
        let start = Instant::now();
        i.await;
        println!("{:?}", start.elapsed());
    }
}

#[cfg(test)]
mod stream_tests {
    use futures::stream;
    use futures::StreamExt;
    use futures::future;
    use std::time::Duration;
    use std::time::Instant;

    #[tokio::test]
    async fn test_iter() {
        let s = stream::iter(vec![1, 2, 3, 4, 5, 6, 7, 8])
            .map(|v| async move {
                println!("A start: {v}");
                let start = Instant::now();
                let dur = Duration::from_millis(20 * v);
                tokio::time::sleep(dur).await;
                println!("A finish: {v} {:?} late", start.elapsed() - dur);
                v
            })
            .buffered(3)
            .then(|v| async move {
                println!("B start: {v}");
                let start = Instant::now();
                let dur = Duration::from_millis(100 * v);
                tokio::time::sleep(dur).await;
                println!("B finish: {v} {:?} late", start.elapsed() - dur);
                v
            })
            .for_each(|_| future::ready(()));
        let start = Instant::now();
        s.await;
        println!("{:?}", start.elapsed());
    }
}
