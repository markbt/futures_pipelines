use futures::Stream;
use pin_project::pin_project;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::ready;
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
        while let Poll::Ready(Some(next)) = this.curr.as_mut().poll_next(cx) {
            this.next.push_back(next);
        }
        if this.next.len() > 0 || this.curr.len() > 0 {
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
        F: FnMut(Self::Item) -> Fut,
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
        F: FnMut(Self::Item) -> Fut,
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    // Items still in-flight when the source exhausts must be delivered.
    // Uses a buffer equal to the item count so the source is exhausted on the
    // first poll, and staggered sleep durations so that later items remain
    // pending after the first one is consumed.
    #[tokio::test(start_paused = true)]
    async fn test_then_buffered_in_flight_items_delivered() {
        let completed = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&completed);

        iter(0..5usize)
            .then_buffered(5, |v| async move {
                tokio::time::sleep(Duration::from_millis(50 * (v as u64 + 1))).await;
            })
            .then(move |()| {
                let c = Arc::clone(&c);
                async move {
                    c.fetch_add(1, Ordering::Relaxed);
                }
            })
            .drain()
            .await;

        assert_eq!(completed.load(Ordering::Relaxed), 5);
    }

    // Results are delivered in source order, and each buffered future completes
    // at its scheduled time even while the sequential outer stage is active.
    // Because poll() always drives the inner stage, the inner futures are never
    // stalled waiting for the outer stage to ask for its next item.
    #[tokio::test(start_paused = true)]
    async fn test_then_buffered_then_ordering() {
        let results: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let r = Arc::clone(&results);
        let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
        let ml = Arc::clone(&max_late);

        iter(1u64..=8)
            .then_buffered(3, |v| async move {
                let t0 = tokio::time::Instant::now();
                let dur = Duration::from_millis(20 * v);
                tokio::time::sleep(dur).await;
                (v, t0.elapsed().saturating_sub(dur))
            })
            .then(move |(v, late)| {
                let r = Arc::clone(&r);
                let ml = Arc::clone(&ml);
                async move {
                    tokio::time::sleep(Duration::from_millis(100 * v)).await;
                    let mut m = ml.lock().unwrap();
                    *m = (*m).max(late);
                    drop(m);
                    r.lock().unwrap().push(v);
                }
            })
            .drain()
            .await;

        assert_eq!(*results.lock().unwrap(), (1u64..=8).collect::<Vec<_>>());
        assert_eq!(
            *max_late.lock().unwrap(),
            Duration::ZERO,
            "inner stage was not driven promptly during sequential outer stage"
        );
    }
}

#[cfg(test)]
mod stream_tests {
    use futures::stream::{self, StreamExt};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    // Results are in source order, but inner futures complete late: the sequential
    // stage does not drive the inner stage while waiting for its current future,
    // so each buffered future can only deliver its result once the outer stage
    // asks for the next item. This is the stream subexecutor problem.
    #[tokio::test(start_paused = true)]
    async fn test_stream_buffered_then_ordering() {
        let max_late: Arc<Mutex<Duration>> = Arc::new(Mutex::new(Duration::ZERO));
        let ml = Arc::clone(&max_late);

        let results: Vec<u64> = stream::iter(1u64..=8)
            .map(|v| async move {
                let t0 = tokio::time::Instant::now();
                let dur = Duration::from_millis(20 * v);
                tokio::time::sleep(dur).await;
                (v, t0.elapsed().saturating_sub(dur))
            })
            .buffered(3)
            .then(move |(v, late)| {
                let ml = Arc::clone(&ml);
                async move {
                    tokio::time::sleep(Duration::from_millis(100 * v)).await;
                    let mut m = ml.lock().unwrap();
                    *m = (*m).max(late);
                    drop(m);
                    v
                }
            })
            .collect()
            .await;

        assert_eq!(results, (1u64..=8).collect::<Vec<_>>());
        // Item 2's sleep (40 ms) fires while B1 runs (100 ms starting at t=20 ms),
        // so its continuation is delayed until t=120 ms — 80 ms late. Later items
        // are delayed by hundreds of milliseconds more.
        assert!(
            *max_late.lock().unwrap() >= Duration::from_millis(50),
            "expected stream to exhibit subexecutor problem"
        );
    }
}
