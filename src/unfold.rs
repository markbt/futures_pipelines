use crate::Pipeline;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// A pipeline that generates items from stateful async logic.
///
/// Created by [`unfold`]. Each step calls the function with the current state
/// and awaits an `Option<(Item, NextState)>`: `Some` yields the item and carries
/// the state forward, `None` ends the pipeline. One future is active at a time,
/// so items are produced in order.
#[pin_project]
pub struct Unfold<S, F, Fut>
where
    Fut: Future,
{
    // The current state; taken (moved into the future) while a step is in flight.
    state: Option<S>,
    func: F,
    #[pin]
    curr: Option<Fut>,
    // The buffered step output — `Some(Some((item, state)))` while an item awaits
    // delivery; `next()` splits it back into item + state. Never `Some(None)`.
    next: Option<Fut::Output>,
    done: bool,
}

/// Create a pipeline from an initial state and an async step function.
///
/// The function is called with the current state and returns a future resolving
/// to `Option<(Item, NextState)>`. Producing `Some((item, next))` yields `item`
/// and continues from `next`; producing `None` ends the pipeline. Unlike
/// [`scan_async`](crate::PipelineExt::scan_async), the state is *owned* by
/// the step future, so it may be used across `await` points.
///
/// ```rust,no_run
/// use futures_pipelines::{unfold, PipelineExt};
/// # #[tokio::main] async fn main() {
/// // Yield 0, 1, 2, 3, 4.
/// let items: Vec<u32> = unfold(0u32, |n| async move {
///     if n < 5 { Some((n, n + 1)) } else { None }
/// })
/// .collect()
/// .await;
/// # }
/// ```
pub fn unfold<S, F, Fut>(init: S, func: F) -> Unfold<S, F, Fut>
where
    F: FnMut(S) -> Fut,
    Fut: Future,
{
    Unfold {
        state: Some(init),
        func,
        curr: None,
        next: None,
        done: false,
    }
}

impl<S, Item, F, Fut> Pipeline for Unfold<S, F, Fut>
where
    F: FnMut(S) -> Fut,
    Fut: Future<Output = Option<(Item, S)>>,
{
    type Item = Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if *this.done {
            return Poll::Ready(());
        }

        loop {
            if let Some(curr) = this.curr.as_mut().as_pin_mut() {
                let out = ready!(curr.poll(cx));
                this.curr.set(None);
                if out.is_some() {
                    // Buffer the whole (item, state); next() splits it.
                    *this.next = Some(out);
                    return Poll::Pending;
                }
                // The step produced None: the pipeline is exhausted.
                *this.done = true;
                return Poll::Ready(());
            } else if this.next.is_none() {
                // Start the next step from the current state.
                let s = this
                    .state
                    .take()
                    .expect("state present when idle and not done");
                this.curr.set(Some((this.func)(s)));
            } else {
                // An item is buffered, waiting to be drained.
                return Poll::Pending;
            }
        }
    }

    fn next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Option<Self::Item> {
        let this = self.project();
        match this.next.take() {
            Some(Some((item, state))) => {
                // Thread the produced state forward for the next step.
                *this.state = Some(state);
                cx.waker().wake_by_ref();
                Some(item)
            }
            _ => None,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.done {
            (0, Some(0))
        } else {
            // Open-ended: the step function decides when to stop.
            (0, None)
        }
    }
}

impl<S, F, Fut> std::fmt::Debug for Unfold<S, F, Fut>
where
    Fut: Future,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Unfold")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}
