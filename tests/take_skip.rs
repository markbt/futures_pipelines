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
async fn take_yields_first_n() {
    let result = collect(iter(1..=100).take(3)).await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn take_zero_yields_nothing() {
    let result = collect(iter(1..=5).take(0)).await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn take_more_than_source() {
    let result = collect(iter(1..=3).take(100)).await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn take_with_empty_source() {
    let result = collect(iter([] as [i32; 0]).take(3)).await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn skip_drops_first_n() {
    let result = collect(iter(1..=5).skip(3)).await;
    assert_eq!(result, vec![4, 5]);
}

#[tokio::test(start_paused = true)]
async fn skip_zero_yields_all() {
    let result = collect(iter(1..=3).skip(0)).await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn skip_more_than_source_yields_nothing() {
    let result = collect(iter(1..=3).skip(100)).await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn skip_with_empty_source() {
    let result = collect(iter([] as [i32; 0]).skip(3)).await;
    assert_eq!(result, Vec::<i32>::new());
}
