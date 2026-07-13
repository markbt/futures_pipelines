use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// Pipeline adaptor that yields items while a fallible async predicate resolves
/// to `Ok(true)` for the `Ok` values, then terminates. `Err` items pass through
/// unchanged.
///
/// The `Ok` item that fails the predicate is consumed and dropped. A predicate
/// error (`Err`) is yielded and then terminates the pipeline. Stream `Err` items
/// are error-transparent. One predicate future is active at a time (source order
/// is preserved); the predicate is called with `&Ok` and its future may not
/// borrow that reference.
///
/// Returned by
/// [`TryPipelineExt::try_take_while_async`](crate::TryPipelineExt::try_take_while_async).
#[pin_project]
pub struct TryTakeWhileAsync<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    #[pin]
    inner: P,
    func: F,
    #[pin]
    curr: Option<Fut>,
    // The `Ok(_)` item under test, held by value while `curr` runs.
    pending: Option<P::Item>,
    next: Option<P::Item>,
    done: bool,
}

impl<P, F, Fut> TryTakeWhileAsync<P, F, Fut>
where
    P: Pipeline,
    Fut: Future,
{
    pub(crate) fn new(inner: P, func: F) -> Self {
        TryTakeWhileAsync {
            inner,
            func,
            curr: None,
            pending: None,
            next: None,
            done: false,
        }
    }
}

impl<P, T, E, F, Fut> Pipeline for TryTakeWhileAsync<P, F, Fut>
where
    P: Pipeline<Item = Result<T, E>>,
    F: FnMut(&T) -> Fut,
    Fut: Future<Output = Result<bool, E>>,
{
    type Item = Result<T, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if *this.done {
            return Poll::Ready(());
        }
        let inner_poll = this.inner.as_mut().poll(cx);

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let verdict = ready!(curr.poll(cx));
                this.curr.set(None);
                match verdict {
                    Ok(true) => {
                        let item = this.pending.take().expect("pending item while curr active");
                        *this.next = Some(item);
                        return Poll::Pending;
                    }
                    Ok(false) => {
                        *this.pending = None;
                        *this.done = true;
                        return Poll::Ready(());
                    }
                    // Predicate error: surface it, then terminate.
                    Err(e) => {
                        *this.pending = None;
                        *this.done = true;
                        *this.next = Some(Err(e));
                        return Poll::Pending;
                    }
                }
            } else if this.next.is_none() {
                match this.inner.as_mut().next(cx) {
                    Some(Ok(v)) => {
                        let fut = (this.func)(&v);
                        this.curr.set(Some(fut));
                        *this.pending = Some(Ok(v));
                    }
                    // Error-transparent: pass the stream Err straight through.
                    Some(Err(e)) => {
                        *this.next = Some(Err(e));
                        return Poll::Pending;
                    }
                    None => return inner_poll,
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

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            return (0, Some(0));
        }
        let extra = self.next.is_some() as usize + self.pending.is_some() as usize;
        (0, self.inner.size_hint().1.map(|h| h.saturating_add(extra)))
    }
}

impl<P, F, Fut> std::fmt::Debug for TryTakeWhileAsync<P, F, Fut>
where
    P: Pipeline + std::fmt::Debug,
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryTakeWhileAsync")
            .field("inner", &self.inner)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}
