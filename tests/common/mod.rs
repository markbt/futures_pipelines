// Shared helpers for the cross-combinator integration/property test files
// (tests/kitchen_sink.rs, tests/property_chains.rs). Not every consumer
// uses every helper, hence the blanket allow.
#![allow(dead_code)]

use futures_pipelines::Pipeline;
use std::future::poll_fn;
use std::pin::pin;

/// Drives a pipeline to completion, collecting every item.
pub async fn collect<P: Pipeline>(pipeline: P) -> Vec<P::Item> {
    let mut p = pin!(pipeline);
    let mut items = Vec::new();
    poll_fn(|cx| {
        let ready = p.as_mut().poll(cx);
        while let Some(item) = p.as_mut().next(cx) {
            items.push(item);
        }
        ready
    })
    .await;
    items
}

/// Like `collect`, but caps the number of `poll()` calls. A combinator that
/// spuriously wakes itself every cycle keeps the task runnable forever,
/// which starves Tokio's `start_paused` clock from ever auto-advancing —
/// an unbounded `.await` would hang instead of failing. This bound turns
/// that into a clear, fast assertion failure.
pub async fn collect_bounded<P: Pipeline>(pipeline: P, max_polls: usize) -> Vec<P::Item> {
    let mut p = pin!(pipeline);
    let mut items = Vec::new();
    let mut count = 0usize;
    poll_fn(|cx| {
        count += 1;
        assert!(
            count <= max_polls,
            "exceeded {max_polls} poll() calls without completing — likely a busy-loop \
             (spurious wake_by_ref in poll()) starving the paused clock from advancing"
        );
        let ready = p.as_mut().poll(cx);
        while let Some(item) = p.as_mut().next(cx) {
            items.push(item);
        }
        ready
    })
    .await;
    items
}

/// Bridges a quickcheck property (synchronous by construction — the
/// `#[quickcheck]`/`quickcheck!` machinery can't drive an `async fn`, and
/// can't compose with `#[tokio::test(start_paused = true)]`) into this
/// crate's async `Pipeline` world. Each call builds a fresh paused-time
/// runtime so generated cases are fully isolated from each other.
/// `tokio::time::pause()` must be called from inside a runtime context, so
/// it happens as the first line inside `block_on`, not before it.
pub fn run_paused<F: std::future::Future>(fut: F) -> F::Output {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        tokio::time::pause();
        fut.await
    })
}
