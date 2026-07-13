use futures_pipelines::{iter, Iter, PipelineExt, TryPipelineExt};
use std::vec::IntoIter;

type Inner = Iter<IntoIter<Result<i32, &'static str>>>;

#[tokio::test(start_paused = true)]
async fn try_flatten_buffered_flattens_ok_inners() {
    let outer: Vec<Result<Inner, &str>> =
        vec![Ok(iter(vec![Ok(1), Ok(2)])), Ok(iter(vec![Ok(3), Ok(4)]))];
    let mut result = iter(outer)
        .try_flatten_buffered(2)
        .collect::<Vec<_>>()
        .await;
    result.sort();
    assert_eq!(result, vec![Ok(1), Ok(2), Ok(3), Ok(4)]);
}

#[tokio::test(start_paused = true)]
async fn try_flatten_buffered_outer_error_surfaces() {
    let outer: Vec<Result<Inner, &str>> =
        vec![Ok(iter(vec![Ok(1)])), Err("outer"), Ok(iter(vec![Ok(2)]))];
    let mut result = iter(outer)
        .try_flatten_buffered(2)
        .collect::<Vec<_>>()
        .await;
    result.sort();
    assert_eq!(result, vec![Ok(1), Ok(2), Err("outer")]);
}

#[tokio::test(start_paused = true)]
async fn try_flatten_buffered_inner_errors_pass_through() {
    let outer: Vec<Result<Inner, &str>> = vec![Ok(iter(vec![Ok(1), Err("inner"), Ok(2)]))];
    let mut result = iter(outer)
        .try_flatten_buffered(2)
        .collect::<Vec<_>>()
        .await;
    result.sort();
    assert_eq!(result, vec![Ok(1), Ok(2), Err("inner")]);
}

#[tokio::test(start_paused = true)]
async fn try_flatten_buffered_empty_outer() {
    let outer: Vec<Result<Inner, &str>> = vec![];
    let result: Vec<Result<i32, &str>> = iter(outer)
        .try_flatten_buffered(2)
        .collect::<Vec<_>>()
        .await;
    assert!(result.is_empty());
}
