use futures_pipelines::{iter, TryPipelineExt};

#[tokio::test(start_paused = true)]
async fn try_concat_joins_ok_strings() {
    let src: Vec<Result<&str, i32>> = vec![Ok("a"), Ok("b"), Ok("c")];
    let result = iter(src).try_concat().await;
    assert_eq!(result, Ok("abc".to_string()));
}

#[tokio::test(start_paused = true)]
async fn try_concat_short_circuits_on_error() {
    let src: Vec<Result<&str, i32>> = vec![Ok("a"), Err(7), Ok("c")];
    let result = iter(src).try_concat().await;
    assert_eq!(result, Err(7));
}

#[tokio::test(start_paused = true)]
async fn try_concat_empty_source() {
    let src: Vec<Result<&str, i32>> = vec![];
    let result = iter(src).try_concat().await;
    assert_eq!(result, Ok(String::new()));
}
