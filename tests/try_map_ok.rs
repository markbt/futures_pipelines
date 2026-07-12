use futures_pipelines::{iter, Pipeline, PipelineExt, TryPipelineExt};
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
async fn map_ok_transforms_ok_values() {
    let result = collect(iter(1..=5).map(Ok::<i32, &str>).map_ok(|x| x * 2)).await;
    assert_eq!(result, vec![Ok(2), Ok(4), Ok(6), Ok(8), Ok(10)]);
}

#[tokio::test(start_paused = true)]
async fn map_ok_preserves_order() {
    let result = collect(
        iter(["a", "b", "c"])
            .map(Ok::<&str, ()>)
            .map_ok(str::to_uppercase),
    )
    .await;
    assert_eq!(
        result,
        vec![
            Ok("A".to_string()),
            Ok("B".to_string()),
            Ok("C".to_string())
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn map_ok_passes_errors_through() {
    // Error transparency: an Err mid-stream is passed through untouched and the
    // Ok items on either side of it are still transformed and delivered.
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("boom"), Ok(3)];
    let result = collect(iter(src).map_ok(|x| x * 10)).await;
    assert_eq!(result, vec![Ok(10), Err("boom"), Ok(30)]);
}

#[tokio::test(start_paused = true)]
async fn map_ok_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = collect(iter(src).map_ok(|x| x * 2)).await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}
