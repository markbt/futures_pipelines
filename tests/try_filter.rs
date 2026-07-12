use futures_pipelines::{iter, Pipeline, TryPipelineExt};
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
async fn try_filter_keeps_matching_ok_passes_err() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Err("e"), Ok(3), Ok(4)];
    let result = collect(iter(src).try_filter(|x| x % 2 == 0)).await;
    // Ok kept iff even; Err always passes through.
    assert_eq!(result, vec![Ok(2), Err("e"), Ok(4)]);
}

#[tokio::test(start_paused = true)]
async fn try_filter_all_ok_rejected_keeps_errors() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("e"), Ok(3)];
    let result = collect(iter(src).try_filter(|_| false)).await;
    assert_eq!(result, vec![Err("e")]);
}

#[tokio::test(start_paused = true)]
async fn try_filter_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = collect(iter(src).try_filter(|_| true)).await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

#[tokio::test(start_paused = true)]
async fn try_filter_map_transforms_filters_and_passes_err() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Err("e"), Ok(3)];
    let result = collect(iter(src).try_filter_map(|x| {
        if x == 3 {
            Err("three") // fallible: an Ok item can produce a new Err
        } else if x % 2 == 0 {
            Ok(Some(x * 10))
        } else {
            Ok(None) // dropped
        }
    }))
    .await;
    // Ok(1)->drop, Ok(2)->Ok(20), Err("e")->pass, Ok(3)->Err("three").
    assert_eq!(result, vec![Ok(20), Err("e"), Err("three")]);
}

#[tokio::test(start_paused = true)]
async fn try_filter_map_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = collect(iter(src).try_filter_map(|x: i32| Ok(Some(x)))).await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}
