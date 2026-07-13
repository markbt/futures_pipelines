use futures_pipelines::{iter, Iter, PipelineExt, TryPipelineExt};
use std::vec::IntoIter;

type Inner = Iter<IntoIter<Result<i32, &'static str>>>;

#[tokio::test(start_paused = true)]
async fn try_flatten_flattens_ok_inners_in_order() {
    let outer: Vec<Result<Inner, &str>> =
        vec![Ok(iter(vec![Ok(1), Ok(2)])), Ok(iter(vec![Ok(3), Ok(4)]))];
    let result = iter(outer).try_flatten().collect::<Vec<_>>().await;
    assert_eq!(result, vec![Ok(1), Ok(2), Ok(3), Ok(4)]);
}

#[tokio::test(start_paused = true)]
async fn try_flatten_outer_error_kept_in_position() {
    let outer: Vec<Result<Inner, &str>> =
        vec![Ok(iter(vec![Ok(1)])), Err("outer"), Ok(iter(vec![Ok(2)]))];
    let result = iter(outer).try_flatten().collect::<Vec<_>>().await;
    assert_eq!(result, vec![Ok(1), Err("outer"), Ok(2)]);
}

#[tokio::test(start_paused = true)]
async fn try_flatten_inner_errors_pass_through() {
    let outer: Vec<Result<Inner, &str>> = vec![Ok(iter(vec![Ok(1), Err("inner"), Ok(2)]))];
    let result = iter(outer).try_flatten().collect::<Vec<_>>().await;
    assert_eq!(result, vec![Ok(1), Err("inner"), Ok(2)]);
}

#[tokio::test(start_paused = true)]
async fn try_flatten_empty_outer() {
    let outer: Vec<Result<Inner, &str>> = vec![];
    let result = iter(outer).try_flatten().collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

#[tokio::test(start_paused = true)]
async fn try_flatten_empty_inners() {
    let outer: Vec<Result<Inner, &str>> = vec![Ok(iter(vec![])), Ok(iter(vec![]))];
    let result = iter(outer).try_flatten().collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}
