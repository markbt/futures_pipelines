use futures_pipelines::{iter, TryPipelineExt};
use std::sync::{Arc, Mutex};

#[tokio::test(start_paused = true)]
async fn try_fold_sums_all_ok() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Ok(3)];
    let result = iter(src).try_fold(0, |acc, x| Ok(acc + x)).await;
    assert_eq!(result, Ok(6));
}

#[tokio::test(start_paused = true)]
async fn try_fold_short_circuits_on_stream_error() {
    let processed = Arc::new(Mutex::new(Vec::new()));
    let p = processed.clone();
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Err("boom"), Ok(3)];
    let result = iter(src)
        .try_fold(0, move |acc, x| {
            p.lock().unwrap().push(x);
            Ok(acc + x)
        })
        .await;
    assert_eq!(result, Err("boom"));
    // Ok(3), which follows the error, must never be processed.
    assert_eq!(*processed.lock().unwrap(), vec![1, 2]);
}

#[tokio::test(start_paused = true)]
async fn try_fold_short_circuits_on_accumulator_error() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Ok(3)];
    let result = iter(src)
        .try_fold(0, |acc, x| if x == 2 { Err("stop") } else { Ok(acc + x) })
        .await;
    assert_eq!(result, Err("stop"));
}

#[tokio::test(start_paused = true)]
async fn try_fold_empty_source_returns_init() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result = iter(src).try_fold(42, |acc, x| Ok(acc + x)).await;
    assert_eq!(result, Ok(42));
}

#[tokio::test(start_paused = true)]
async fn try_for_each_runs_and_short_circuits() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = seen.clone();
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Err("boom"), Ok(3)];
    let result = iter(src)
        .try_for_each(move |x| {
            s.lock().unwrap().push(x);
            Ok(())
        })
        .await;
    assert_eq!(result, Err("boom"));
    assert_eq!(*seen.lock().unwrap(), vec![1, 2]);
}

#[tokio::test(start_paused = true)]
async fn try_for_each_all_ok() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2)];
    let result = iter(src).try_for_each(|_| Ok(())).await;
    assert_eq!(result, Ok(()));
}

#[tokio::test(start_paused = true)]
async fn try_collect_gathers_ok() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Ok(2), Ok(3)];
    let result: Result<Vec<i32>, &str> = iter(src).try_collect::<Vec<_>>().await;
    assert_eq!(result, Ok(vec![1, 2, 3]));
}

#[tokio::test(start_paused = true)]
async fn try_collect_short_circuits_on_error() {
    let src: Vec<Result<i32, &str>> = vec![Ok(1), Err("boom"), Ok(3)];
    let result: Result<Vec<i32>, &str> = iter(src).try_collect::<Vec<_>>().await;
    assert_eq!(result, Err("boom"));
}

#[tokio::test(start_paused = true)]
async fn try_collect_empty_source() {
    let src: Vec<Result<i32, &str>> = vec![];
    let result: Result<Vec<i32>, &str> = iter(src).try_collect::<Vec<_>>().await;
    assert_eq!(result, Ok(vec![]));
}
