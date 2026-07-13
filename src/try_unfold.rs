use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// A [`TryPipeline`](crate::TryPipeline) that generates fallible items from
/// stateful async logic.
///
/// Created by [`try_unfold`]. Each step awaits `Result<Option<(Item, NextState)>,
/// E>`: `Ok(Some((item, next)))` yields `Ok(item)` and carries the state forward,
/// `Ok(None)` ends the pipeline, and `Err(e)` yields `Err(e)` and then ends
/// (short-circuit). One future is active at a time, so items are produced in
/// order.
#[pin_project]
pub struct TryUnfold<S, F, Fut>
where
    Fut: Future,
{
    state: Option<S>,
    func: F,
    #[pin]
    curr: Option<Fut>,
    // The buffered step output. `Some(Ok(Some((item, state))))` while an item
    // awaits delivery, or `Some(Err(e))` for a terminal error; never
    // `Some(Ok(None))`.
    next: Option<Fut::Output>,
    done: bool,
}

/// Create a fallible pipeline from an initial state and a fallible async step
/// function.
///
/// The function returns a future resolving to `Result<Option<(Item, NextState)>,
/// E>`: `Ok(Some((item, next)))` yields `Ok(item)` and continues from `next`,
/// `Ok(None)` ends the pipeline, and `Err(e)` yields `Err(e)` and ends. Like
/// [`unfold`](crate::unfold()), the state is owned by the step future (usable
/// across `await` points).
///
/// ```rust,no_run
/// use futures_pipelines::{try_unfold, TryPipelineExt};
/// # #[tokio::main] async fn main() {
/// // Yield Ok(0), Ok(1), Ok(2), then stop.
/// let items: Result<Vec<u32>, ()> = try_unfold(0u32, |n| async move {
///     if n < 3 { Ok(Some((n, n + 1))) } else { Ok(None) }
/// })
/// .try_collect()
/// .await;
/// # }
/// ```
pub fn try_unfold<S, F, Fut>(init: S, func: F) -> TryUnfold<S, F, Fut>
where
    F: FnMut(S) -> Fut,
    Fut: Future,
{
    TryUnfold {
        state: Some(init),
        func,
        curr: None,
        next: None,
        done: false,
    }
}

impl<S, Item, E, F, Fut> Pipeline for TryUnfold<S, F, Fut>
where
    F: FnMut(S) -> Fut,
    Fut: Future<Output = Result<Option<(Item, S)>, E>>,
{
    type Item = Result<Item, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if *this.done {
            return Poll::Ready(());
        }

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let out = ready!(curr.poll(cx));
                this.curr.set(None);
                match out {
                    Ok(Some(pair)) => {
                        // Buffer the whole (item, state); next() splits it.
                        *this.next = Some(Ok(Some(pair)));
                        return Poll::Pending;
                    }
                    Ok(None) => {
                        *this.done = true;
                        return Poll::Ready(());
                    }
                    // Error: surface it, then the pipeline is exhausted.
                    Err(e) => {
                        *this.done = true;
                        *this.next = Some(Err(e));
                        return Poll::Pending;
                    }
                }
            } else if this.next.is_none() {
                let s = this
                    .state
                    .take()
                    .expect("state present when idle and not done");
                this.curr.set(Some((this.func)(s)));
            } else {
                return Poll::Pending;
            }
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        match this.next.take() {
            Some(Ok(Some((item, state)))) => {
                *this.state = Some(state);
                cx.waker().wake_by_ref();
                Some(Ok(item))
            }
            Some(Err(e)) => {
                cx.waker().wake_by_ref();
                Some(Err(e))
            }
            _ => None,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            (0, Some(0))
        } else {
            (0, None)
        }
    }
}

impl<S, F, Fut> std::fmt::Debug for TryUnfold<S, F, Fut>
where
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryUnfold")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}
