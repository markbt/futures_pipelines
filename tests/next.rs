//! `PipelineExt::next()` — the manual, one-item-at-a-time async consumer.

use futures_pipelines::{iter, PipelineExt};
use std::time::Duration;

#[tokio::test]
async fn next_yields_items_in_order_then_none() {
    let mut p = iter(0..3);
    assert_eq!(p.next().await, Some(0));
    assert_eq!(p.next().await, Some(1));
    assert_eq!(p.next().await, Some(2));
    assert_eq!(p.next().await, None);
    // Stays exhausted.
    assert_eq!(p.next().await, None);
}

#[tokio::test]
async fn next_on_empty_source_is_none() {
    let mut p = iter(0..0);
    assert_eq!(p.next().await, None);
}

/// The important case: `next()` must park while buffered futures are still
/// settling instead of treating an interim `None` as end-of-stream. A
/// `then_buffered` pipeline is `Unpin` (its futures live inside `FuturesOrdered`),
/// so no boxing is needed.
#[tokio::test(start_paused = true)]
async fn next_drives_buffered_futures_to_completion() {
    let mut p = iter(1u64..=4).then_buffered(4, |v| async move {
        tokio::time::sleep(Duration::from_millis(10 * v)).await;
        v
    });
    let mut got = Vec::new();
    while let Some(v) = p.next().await {
        got.push(v);
    }
    assert_eq!(got, vec![1, 2, 3, 4]);
}

/// A sequential `then` pipeline is `!Unpin`; `boxed_local` makes it `Unpin` so
/// `next()` accepts it.
#[tokio::test(start_paused = true)]
async fn next_works_on_a_boxed_sequential_pipeline() {
    let mut p = iter(1u64..=3)
        .then(|v| async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            v * 2
        })
        .boxed_local();
    let mut got = Vec::new();
    while let Some(v) = p.next().await {
        got.push(v);
    }
    assert_eq!(got, vec![2, 4, 6]);
}
