use futures_pipelines::{iter, PipelineExt, TryPipelineExt};

#[tokio::test(start_paused = true)]
async fn try_next_yields_items_then_none() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2)];
    let mut p = iter(src);
    assert_eq!(p.try_next().await, Ok(Some(1)));
    assert_eq!(p.try_next().await, Ok(Some(2)));
    assert_eq!(p.try_next().await, Ok(None));
}

#[tokio::test(start_paused = true)]
async fn try_next_surfaces_error_without_terminating() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("boom"), Ok(3)];
    let mut p = iter(src);
    assert_eq!(p.try_next().await, Ok(Some(1)));
    assert_eq!(p.try_next().await, Err("boom"));
    // The error is surfaced but the source is intact: driving continues.
    assert_eq!(p.try_next().await, Ok(Some(3)));
    assert_eq!(p.try_next().await, Ok(None));
}

#[tokio::test(start_paused = true)]
async fn try_next_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let mut p = iter(src);
    assert_eq!(p.try_next().await, Ok(None));
}

#[tokio::test(start_paused = true)]
async fn try_next_on_boxed_non_unpin_chain() {
    // `and_then` holds an in-flight future, so it is not Unpin; boxing makes it
    // Unpin (Pin<Box<_>> always is), which is how try_next is used on such chains.
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2)];
    let mut p = iter(src)
        .and_then(|x| async move { Ok::<i32, &str>(x * 10) })
        .boxed();
    assert_eq!(p.try_next().await, Ok(Some(10)));
    assert_eq!(p.try_next().await, Ok(Some(20)));
    assert_eq!(p.try_next().await, Ok(None));
}
