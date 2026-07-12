use futures_pipelines::{iter, TryPipelineExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn try_fold_async_sums_all_ok() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Ok(3)];
    let result = iter(src)
        .try_fold_async(0, |acc, x| async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Ok::<i32, &str>(acc + x)
        })
        .await;
    assert_eq!(result, Ok(6));
}

#[tokio::test(start_paused = true)]
async fn try_fold_async_short_circuits_on_stream_error() {
    let processed = Arc::new(Mutex::new(Vec::new()));
    let p = processed.clone();
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Err("boom"), Ok(3)];
    let result = iter(src)
        .try_fold_async(0, move |acc, x| {
            let p = p.clone();
            async move {
                p.lock().unwrap().push(x);
                Ok::<i32, &str>(acc + x)
            }
        })
        .await;
    assert_eq!(result, Err("boom"));
    // Ok(3), which follows the error, must never be processed.
    assert_eq!(*processed.lock().unwrap(), vec![1, 2]);
}

#[tokio::test(start_paused = true)]
async fn try_fold_async_short_circuits_on_accumulator_error() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Ok(3)];
    let result = iter(src)
        .try_fold_async(0, |acc, x| async move {
            if x == 2 {
                Err("stop")
            } else {
                Ok(acc + x)
            }
        })
        .await;
    assert_eq!(result, Err("stop"));
}

#[tokio::test(start_paused = true)]
async fn try_fold_async_empty_source_returns_init() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src)
        .try_fold_async(42, |acc, x| async move { Ok::<i32, &str>(acc + x) })
        .await;
    assert_eq!(result, Ok(42));
}
