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
async fn map_transforms_all_items() {
    let result = collect(iter(1..=5).map(|x| x * 2)).await;
    assert_eq!(result, vec![2, 4, 6, 8, 10]);
}

#[tokio::test(start_paused = true)]
async fn map_preserves_order() {
    let result = collect(iter(["a", "b", "c"]).map(|s| s.to_uppercase())).await;
    assert_eq!(result, vec!["A", "B", "C"]);
}

#[tokio::test(start_paused = true)]
async fn map_empty_source() {
    let result = collect(iter([] as [i32; 0]).map(|x| x * 2)).await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn filter_keeps_matching_items() {
    let result = collect(iter(1..=6).filter(|x| x % 2 == 0)).await;
    assert_eq!(result, vec![2, 4, 6]);
}

#[tokio::test(start_paused = true)]
async fn filter_empty_when_none_match() {
    let result = collect(iter(1..=5).filter(|x| *x > 10)).await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn filter_empty_source() {
    let result = collect(iter([] as [i32; 0]).filter(|x| *x > 0)).await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn filter_map_transforms_and_filters() {
    let result =
        collect(iter(1..=5).filter_map(|x| if x % 2 == 0 { Some(x * 10) } else { None })).await;
    assert_eq!(result, vec![20, 40]);
}

#[tokio::test(start_paused = true)]
async fn filter_map_all_none_yields_empty() {
    let result = collect(iter(1..=3).filter_map(|_| Option::<i32>::None)).await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test(start_paused = true)]
async fn filter_map_empty_source() {
    let result = collect(iter([] as [i32; 0]).filter_map(Some)).await;
    assert_eq!(result, Vec::<i32>::new());
}
