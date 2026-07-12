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
async fn map_err_transforms_errors_and_passes_ok() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("boom"), Ok(3)];
    let result = collect(iter(src).map_err(|e| format!("err: {e}"))).await;
    assert_eq!(result, vec![Ok(1), Err("err: boom".to_string()), Ok(3)]);
}

#[tokio::test(start_paused = true)]
async fn map_err_all_ok_untouched() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2)];
    let result = collect(iter(src).map_err(|_| 0u8)).await;
    assert_eq!(result, vec![Ok(1), Ok(2)]);
}

#[tokio::test(start_paused = true)]
async fn map_err_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = collect(iter(src).map_err(|e| format!("{e}"))).await;
    assert_eq!(result, Vec::<Result<i32, String>>::new());
}

#[tokio::test(start_paused = true)]
async fn err_into_converts_error_type() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("boom"), Ok(3)];
    let result: Vec<Result<i32, String>> = collect(iter(src).err_into::<String>()).await;
    assert_eq!(result, vec![Ok(1), Err("boom".to_string()), Ok(3)]);
}

#[tokio::test(start_paused = true)]
async fn err_into_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result: Vec<Result<i32, String>> = collect(iter(src).err_into::<String>()).await;
    assert_eq!(result, Vec::<Result<i32, String>>::new());
}
