use futures_pipelines::{iter, Pipeline, PipelineExt};
use std::future::poll_fn;
use std::pin::pin;

async fn collect<P: Pipeline>(pipeline: P) -> Vec<P::Item> {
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

#[tokio::test(start_paused = true)]
async fn enumerate_pairs_correct_indices() {
    let result = collect(iter(['a', 'b', 'c']).enumerate()).await;
    assert_eq!(result, vec![(0, 'a'), (1, 'b'), (2, 'c')]);
}

#[tokio::test(start_paused = true)]
async fn enumerate_empty_source() {
    let result = collect(iter(std::iter::empty::<u8>()).enumerate()).await;
    assert_eq!(result, vec![]);
}

#[tokio::test(start_paused = true)]
async fn inspect_calls_side_effect() {
    let mut sum = 0usize;
    let result = collect(iter(1..=3).inspect(|x| sum += x)).await;
    assert_eq!(result, vec![1, 2, 3]);
    assert_eq!(sum, 6);
}

#[tokio::test(start_paused = true)]
async fn inspect_does_not_alter_items() {
    let result = collect(iter(10..=12).inspect(|_| {})).await;
    assert_eq!(result, vec![10, 11, 12]);
}

#[tokio::test(start_paused = true)]
async fn inspect_empty_source() {
    let mut calls = 0usize;
    let result = collect(iter([] as [i32; 0]).inspect(|_| calls += 1)).await;
    assert_eq!(result, Vec::<i32>::new());
    assert_eq!(calls, 0);
}
