use futures_pipelines::{iter, PipelineExt, TryPipelineExt};
use std::future::{ready, Ready};
use std::time::Duration;

type ReadyRes = Ready<Result<i32, &'static str>>;

#[tokio::test(start_paused = true)]
async fn try_buffered_runs_ok_futures_in_order_and_passes_err() {
    let src: Vec<Result<ReadyRes, &str>> = vec![Ok(ready(Ok(1))), Err("e"), Ok(ready(Ok(3)))];
    let result = iter(src).try_buffered(2).collect::<Vec<_>>().await;
    assert_eq!(result, vec![Ok(1), Err("e"), Ok(3)]);
}

#[tokio::test(start_paused = true)]
async fn try_buffered_unordered_passes_err() {
    let src: Vec<Result<ReadyRes, &str>> = vec![Ok(ready(Ok(1))), Err("e"), Ok(ready(Ok(3)))];
    let mut result = iter(src)
        .try_buffered_unordered(3)
        .collect::<Vec<_>>()
        .await;
    result.sort();
    // Ord on Result puts all Ok before Err.
    assert_eq!(result, vec![Ok(1), Ok(3), Err("e")]);
}

#[tokio::test(start_paused = true)]
async fn try_buffered_unordered_runs_concurrently() {
    // Homogeneous async-block future type via a closure; reverse the delays so
    // completion order differs from source order.
    let src = (1u64..=4).map(|x| {
        Ok::<_, &str>(async move {
            tokio::time::sleep(Duration::from_millis(10 * (5 - x))).await;
            Ok::<u64, &str>(x * 10)
        })
    });
    let mut result = iter(src)
        .try_buffered_unordered(4)
        .collect::<Vec<_>>()
        .await;
    result.sort();
    assert_eq!(result, vec![Ok(10), Ok(20), Ok(30), Ok(40)]);
}

#[tokio::test(start_paused = true)]
async fn try_buffered_empty_source() {
    let src: Vec<Result<ReadyRes, &str>> = vec![];
    let result = iter(src).try_buffered(2).collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<Result<i32, &str>>::new());
}

#[test]
#[should_panic(expected = "buffer must be greater than zero")]
fn try_buffered_zero_buffer_panics() {
    let src: Vec<Result<ReadyRes, &str>> = vec![Ok(ready(Ok(1)))];
    let _ = iter(src).try_buffered(0);
}
